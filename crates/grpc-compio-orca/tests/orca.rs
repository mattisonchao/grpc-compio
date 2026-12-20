//! ORCA end to end: per-call reports in trailers, server metrics, and the
//! out-of-band stream, between a grpc-compio server and client. Runs on
//! compio and on compio-sim.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use futures_util::stream;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt;
use grpc_compio::server::{Listener, ListenerOptions, Router, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status};
use grpc_compio_orca::client::{LoadReportLayer, OobWatcher};
use grpc_compio_orca::{
    BackendMetrics, CallMetricRecorder, OrcaLoadReport, OrcaService, ServerMetricRecorder,
    load_report,
};

mod pb {
    #![allow(missing_docs)]
    grpc_compio::include_proto!("orca.test");
}

use pb::echo_client::EchoClient;
use pb::echo_server::{Echo, EchoServer};
use pb::{EchoRequest, EchoResponse};

/// Records metrics on each call as its message says, then answers or
/// fails.
#[derive(Debug)]
struct Recording;

/// What `Recording` records for every message but `"none"`.
fn record(metrics: &CallMetricRecorder) {
    metrics
        .record_cpu_utilization(0.5)
        .record_memory_utilization(0.25)
        .record_application_utilization(1.5)
        .record_qps(100.0)
        .record_eps(2.0)
        .record_utilization("disk", 0.75)
        .record_request_cost("db_rows", 1234.0)
        .record_named_metric("queue", 7.0);
}

fn expected() -> OrcaLoadReport {
    OrcaLoadReport {
        cpu_utilization: 0.5,
        mem_utilization: 0.25,
        application_utilization: 1.5,
        rps_fractional: 100.0,
        eps: 2.0,
        utilization: named(&[("disk", 0.75)]),
        request_cost: named(&[("db_rows", 1234.0)]),
        named_metrics: named(&[("queue", 7.0)]),
        ..Default::default()
    }
}

fn named(pairs: &[(&str, f64)]) -> HashMap<String, f64> {
    pairs.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect()
}

impl Echo for Recording {
    async fn unary(&self, request: Request<EchoRequest>) -> Result<Response<EchoResponse>, Status> {
        let metrics = CallMetricRecorder::from_request(&request).expect("a recorder");
        let message = request.get_ref().message.clone();
        if message != "none" {
            record(metrics);
        }
        if message == "fail" {
            return Err(Status::resource_exhausted("overloaded"));
        }
        Ok(Response::new(EchoResponse { message }))
    }

    type ServerStreamingStream = stream::Iter<std::vec::IntoIter<Result<EchoResponse, Status>>>;

    async fn server_streaming(
        &self,
        request: Request<EchoRequest>,
    ) -> Result<Response<Self::ServerStreamingStream>, Status> {
        record(CallMetricRecorder::from_request(&request).expect("a recorder"));
        let reply = |m: &str| {
            Ok(EchoResponse {
                message: m.to_owned(),
            })
        };
        Ok(Response::new(stream::iter(vec![reply("a"), reply("b")])))
    }
}

/// A one-shot signal, for shutting a server down.
#[derive(Clone, Default)]
struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

struct Running {
    addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }

    fn channel(&self) -> Channel {
        Endpoint::from_shared(format!("http://{}", self.addr))
            .unwrap()
            .connect_lazy()
    }
}

/// Counts the calls to each method the server sees start.
#[derive(Clone, Default)]
struct Calls(Rc<RefCell<HashMap<String, usize>>>);

impl Calls {
    fn of(&self, method: &str) -> usize {
        self.0.borrow().get(method).copied().unwrap_or(0)
    }
}

struct NoSpan;

impl CallSpan for NoSpan {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Calls {
    type Span = NoSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> NoSpan {
        *self
            .0
            .borrow_mut()
            .entry(call.path().to_owned())
            .or_default() += 1;
        NoSpan
    }
}

const STREAM_CORE_METRICS: &str = "/xds.service.orca.v3.OpenRcaService/StreamCoreMetrics";

/// Serves the router `build` makes on this core, on a free port, counting
/// calls into `calls`.
async fn start(calls: &Calls, build: impl FnOnce(Server) -> Router) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let router = build(Server::builder().observer(calls.clone()));
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
}

fn echo(message: &str) -> EchoRequest {
    EchoRequest {
        message: message.to_owned(),
    }
}

#[test]
fn unary_reports_in_trailers() {
    rt::test(|| async {
        let calls = Calls::default();
        let server = start(&calls, |mut s| {
            s.add_service(BackendMetrics::new(EchoServer::new(Recording)))
        })
        .await;
        let client = EchoClient::new(server.channel());

        let response = client.unary(echo("hi")).await.unwrap();
        let trailers = response.trailers().expect("trailers");
        assert_eq!(load_report(trailers).unwrap(), Some(expected()));

        // Nothing recorded: no trailer.
        let response = client.unary(echo("none")).await.unwrap();
        let report = response.trailers().map(|t| load_report(t).unwrap());
        assert_eq!(report.flatten(), None);

        // A failed call reports too, in its status.
        let status = client.unary(echo("fail")).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(load_report(status.metadata()).unwrap(), Some(expected()));

        server.shutdown().await;
    });
}

#[test]
fn streaming_reports_in_trailers() {
    rt::test(|| async {
        let calls = Calls::default();
        let server = start(&calls, |mut s| {
            s.add_service(BackendMetrics::new(EchoServer::new(Recording)))
        })
        .await;
        let client = EchoClient::new(server.channel());

        let mut stream = client
            .server_streaming(echo("hi"))
            .await
            .unwrap()
            .into_inner();
        let mut got = Vec::new();
        while let Some(reply) = stream.message().await.unwrap() {
            got.push(reply.message);
        }
        assert_eq!(got, ["a", "b"]);
        let trailers = stream.trailers().await.unwrap().expect("trailers");
        assert_eq!(load_report(&trailers).unwrap(), Some(expected()));

        server.shutdown().await;
    });
}

#[test]
fn server_metrics_fill_in() {
    rt::test(|| async {
        let calls = Calls::default();
        let server_metrics = ServerMetricRecorder::new();
        server_metrics.set_cpu_utilization(0.9);
        server_metrics.set_eps(9.0);
        server_metrics.set_named_utilization("net", 0.1);
        server_metrics.set_named_utilization("disk", 0.2);
        let recorder = server_metrics.clone();
        let server = start(&calls, move |mut s| {
            s.add_service(BackendMetrics::new(EchoServer::new(Recording)).server_metrics(&recorder))
        })
        .await;
        let client = EchoClient::new(server.channel());

        // Only the server's metrics.
        let response = client.unary(echo("none")).await.unwrap();
        let report = load_report(response.trailers().unwrap()).unwrap().unwrap();
        assert_eq!(
            report,
            OrcaLoadReport {
                cpu_utilization: 0.9,
                eps: 9.0,
                utilization: named(&[("net", 0.1), ("disk", 0.2)]),
                ..Default::default()
            }
        );

        // The call's own values win.
        let response = client.unary(echo("hi")).await.unwrap();
        let report = load_report(response.trailers().unwrap()).unwrap().unwrap();
        let mut want = expected();
        want.utilization.insert("net".to_owned(), 0.1);
        assert_eq!(report, want);

        // An update from another thread shows on the next call.
        let writer = server_metrics.clone();
        let update = move || {
            std::thread::spawn(move || writer.set_cpu_utilization(0.3))
                .join()
                .unwrap()
        };
        // compio-sim does not simulate threads: the thread runs outside the
        // simulation, and is joined before the test goes on.
        #[cfg(not(compio_sim))]
        update();
        #[cfg(compio_sim)]
        compio_sim::outside_simulation(update);
        let response = client.unary(echo("none")).await.unwrap();
        let report = load_report(response.trailers().unwrap()).unwrap().unwrap();
        assert_eq!(report.cpu_utilization, 0.3);

        server.shutdown().await;
    });
}

#[test]
fn per_call_listener_sees_every_report() {
    rt::test(|| async {
        let calls = Calls::default();
        let server = start(&calls, |mut s| {
            s.add_service(BackendMetrics::new(EchoServer::new(Recording)))
        })
        .await;
        let seen = Rc::new(RefCell::new(Vec::new()));
        let sink = seen.clone();
        let channel = server.channel().layer(LoadReportLayer::new(move |report| {
            sink.borrow_mut().push(report.clone());
        }));
        let client = EchoClient::new(channel);

        client.unary(echo("hi")).await.unwrap();
        client.unary(echo("none")).await.unwrap();
        client.unary(echo("fail")).await.unwrap_err();
        let mut stream = client
            .server_streaming(echo("hi"))
            .await
            .unwrap()
            .into_inner();
        while stream.message().await.unwrap().is_some() {}

        assert_eq!(*seen.borrow(), vec![expected(); 3]);
        server.shutdown().await;
    });
}

/// Reports a listener got, with when they came.
#[derive(Clone, Default)]
struct Seen(Rc<RefCell<Vec<(std::time::Instant, OrcaLoadReport)>>>);

impl Seen {
    fn listener(&self) -> impl Fn(&OrcaLoadReport) + 'static {
        let seen = self.clone();
        move |report| seen.0.borrow_mut().push((rt::now(), report.clone()))
    }

    fn len(&self) -> usize {
        self.0.borrow().len()
    }

    async fn wait_for(&self, n: usize) {
        rt::timeout(Duration::from_secs(10), async {
            while self.len() < n {
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("reports in time");
    }
}

const MS: Duration = Duration::from_millis(1);

#[test]
fn out_of_band_reports() {
    rt::test(|| async {
        let calls = Calls::default();
        let server_metrics = ServerMetricRecorder::new();
        server_metrics.set_cpu_utilization(0.5);
        server_metrics.set_named_utilization("disk", 0.25);
        let recorder = server_metrics.clone();
        let server = start(&calls, move |mut s| {
            s.add_service(
                OrcaService::new(&recorder)
                    .min_report_interval(20 * MS)
                    .into_server(),
            )
        })
        .await;
        let watcher = OobWatcher::new(server.channel());

        let slow = Seen::default();
        let slow_listener = watcher.register(100 * MS, slow.listener());
        slow.wait_for(1).await;
        let first = slow.0.borrow()[0].1.clone();
        assert_eq!(first.cpu_utilization, 0.5);
        assert_eq!(first.utilization, named(&[("disk", 0.25)]));

        server_metrics.set_cpu_utilization(0.75);
        slow.wait_for(3).await;
        {
            // Spaced by the interval when sent; the network may move them a
            // little when received.
            let seen = slow.0.borrow();
            assert!(
                seen[2].0 - seen[1].0 >= 80 * MS,
                "{:?}",
                seen[2].0 - seen[1].0
            );
            assert_eq!(seen[2].1.cpu_utilization, 0.75);
        }
        assert_eq!(calls.of(STREAM_CORE_METRICS), 1);

        // A listener that wants reports more often: the stream is reopened
        // at its interval, and both listeners get every report.
        let fast = Seen::default();
        let fast_listener = watcher.register(Duration::ZERO, fast.listener());
        fast.wait_for(7).await;
        assert_eq!(calls.of(STREAM_CORE_METRICS), 2);
        {
            // The server raised the interval to its 20 ms minimum. One gap
            // can arrive short when the report before it was delivered
            // late (slow CI machines), so measure four gaps: at least
            // 80 ms when sent, and nowhere near 0 had it not been raised.
            let seen = fast.0.borrow();
            let gaps = seen[6].0 - seen[2].0;
            assert!(gaps >= 60 * MS, "{gaps:?}");
        }
        let before = slow.len();
        slow.wait_for(before + 1).await;

        // Once the fast one goes, back to the slow interval.
        drop(fast_listener);
        let fast_count = fast.len();
        slow.wait_for(slow.len() + 2).await;
        assert_eq!(calls.of(STREAM_CORE_METRICS), 3);
        assert_eq!(fast.len(), fast_count, "a dropped listener hears nothing");

        // With no one listening, the stream closes and nothing more comes.
        drop(slow_listener);
        let slow_count = slow.len();
        rt::sleep(300 * MS).await;
        assert_eq!(slow.len(), slow_count);
        assert_eq!(calls.of(STREAM_CORE_METRICS), 3);

        // A new listener opens it again.
        let again = Seen::default();
        let _again = watcher.register(50 * MS, again.listener());
        again.wait_for(1).await;
        assert_eq!(calls.of(STREAM_CORE_METRICS), 4);
        assert!(format!("{watcher:?}").contains("listeners: 1"));

        drop(watcher);
        server.shutdown().await;
    });
}

#[test]
fn out_of_band_stops_on_unimplemented() {
    rt::test(|| async {
        let calls = Calls::default();
        // A server with no OpenRcaService.
        let server = start(&calls, |mut s| {
            s.add_service(BackendMetrics::new(EchoServer::new(Recording)))
        })
        .await;
        let watcher = OobWatcher::new(server.channel());
        let seen = Seen::default();
        let _listener = watcher.register(10 * MS, seen.listener());

        rt::timeout(Duration::from_secs(10), async {
            while calls.of(STREAM_CORE_METRICS) == 0 {
                rt::sleep(5 * MS).await;
            }
        })
        .await
        .expect("the stream was tried");
        // Longer than the first backoff: no second try.
        rt::sleep(Duration::from_millis(2500)).await;
        assert_eq!(calls.of(STREAM_CORE_METRICS), 1);
        assert_eq!(seen.len(), 0);

        drop(watcher);
        server.shutdown().await;
    });
}

#[test]
fn out_of_band_reopens_failed_streams() {
    use grpc_compio_orca::pb::{OpenRcaService, OpenRcaServiceServer, OrcaLoadReportRequest};

    /// Fails every odd call at once; every even one sends two reports,
    /// numbered by the call, then fails.
    struct Flaky(Cell<u32>);

    impl OpenRcaService for Flaky {
        type StreamCoreMetricsStream =
            stream::Iter<std::vec::IntoIter<Result<OrcaLoadReport, Status>>>;

        async fn stream_core_metrics(
            &self,
            _request: Request<OrcaLoadReportRequest>,
        ) -> Result<Response<Self::StreamCoreMetricsStream>, Status> {
            let n = self.0.get() + 1;
            self.0.set(n);
            if n % 2 == 1 {
                return Err(Status::unavailable("not yet"));
            }
            let report = Ok(OrcaLoadReport {
                rps_fractional: f64::from(n),
                ..Default::default()
            });
            Ok(Response::new(stream::iter(vec![
                report.clone(),
                report,
                Err(Status::internal("lost it")),
            ])))
        }
    }

    rt::test(|| async {
        let calls = Calls::default();
        let server = start(&calls, |mut s| {
            s.add_service(OpenRcaServiceServer::new(Flaky(Cell::new(0))))
        })
        .await;
        let watcher = OobWatcher::new(server.channel());
        let seen = Seen::default();
        let start = rt::now();
        let _listener = watcher.register(10 * MS, seen.listener());

        // Call 1 fails without a report: call 2 comes after the first
        // backoff (1s, less up to 20% jitter).
        seen.wait_for(2).await;
        assert!(seen.0.borrow()[0].0 - start >= 800 * MS);
        assert_eq!(seen.0.borrow()[1].1.rps_fractional, 2.0);

        // Call 2 delivered, then failed: call 3 straight away (it fails),
        // then call 4 after the backoff, which the reports reset.
        seen.wait_for(4).await;
        let seen_at = |i: usize| seen.0.borrow()[i].0;
        let gap = seen_at(2) - seen_at(1);
        assert!(gap >= 800 * MS && gap < 1300 * MS, "{gap:?}");
        assert_eq!(seen.0.borrow()[3].1.rps_fractional, 4.0);
        // Call 4 failed after its reports too: call 5 may be open already.
        let opened = calls.of(STREAM_CORE_METRICS);
        assert!((4..=5).contains(&opened), "{opened}");

        drop(watcher);
        server.shutdown().await;
    });
}

#[test]
fn recorder_is_absent_without_the_wrapper() {
    rt::test(|| async {
        struct Bare(Rc<Cell<bool>>);
        impl Echo for Bare {
            async fn unary(
                &self,
                request: Request<EchoRequest>,
            ) -> Result<Response<EchoResponse>, Status> {
                self.0
                    .set(CallMetricRecorder::from_request(&request).is_some());
                Ok(Response::new(EchoResponse::default()))
            }
            type ServerStreamingStream = stream::Empty<Result<EchoResponse, Status>>;
            async fn server_streaming(
                &self,
                _request: Request<EchoRequest>,
            ) -> Result<Response<Self::ServerStreamingStream>, Status> {
                Ok(Response::new(stream::empty()))
            }
        }

        let calls = Calls::default();
        let had = Rc::new(Cell::new(true));
        let flag = had.clone();
        let server = start(&calls, move |mut s| {
            s.add_service(EchoServer::new(Bare(flag)))
        })
        .await;
        let response = EchoClient::new(server.channel())
            .unary(echo("hi"))
            .await
            .unwrap();
        assert!(!had.get());
        let report = response.trailers().map(|t| load_report(t).unwrap());
        assert_eq!(report.flatten(), None);
        server.shutdown().await;
    });
}

/// Runs the vendored `protoc` on the ORCA load report proto with `args`,
/// feeding it `input`.
fn protoc(args: &[&str], input: &[u8]) -> Vec<u8> {
    // A host tool: under compio-sim it runs outside the simulation.
    #[cfg(compio_sim)]
    return compio_sim::outside_simulation(|| run_protoc(args, input));
    #[cfg(not(compio_sim))]
    run_protoc(args, input)
}

fn run_protoc(args: &[&str], input: &[u8]) -> Vec<u8> {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/proto");
    let mut child = Command::new(protoc_bin_vendored::protoc_bin_path().unwrap())
        .arg(format!("--proto_path={dir}"))
        .args(args)
        .arg("xds/data/orca/v3/orca_load_report.proto")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("protoc runs");
    child.stdin.take().unwrap().write_all(input).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "protoc failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

const MESSAGE: &str = "--decode=xds.data.orca.v3.OrcaLoadReport";

/// The trailer a real call sends is the proto's `OrcaLoadReport`, as
/// `protoc` itself reads it.
#[test]
fn trailer_decodes_with_protoc() {
    rt::test(|| async {
        let calls = Calls::default();
        let server = start(&calls, |mut s| {
            s.add_service(BackendMetrics::new(EchoServer::new(Recording)))
        })
        .await;
        let response = EchoClient::new(server.channel())
            .unary(echo("hi"))
            .await
            .unwrap();
        let bytes = response
            .trailers()
            .unwrap()
            .get_bin(grpc_compio_orca::LOAD_REPORT_TRAILER)
            .expect("the trailer")
            .to_bytes()
            .unwrap();
        server.shutdown().await;

        let text = String::from_utf8(protoc(&[MESSAGE], &bytes)).unwrap();
        assert_eq!(
            text,
            "cpu_utilization: 0.5\n\
             mem_utilization: 0.25\n\
             request_cost {\n  key: \"db_rows\"\n  value: 1234\n}\n\
             utilization {\n  key: \"disk\"\n  value: 0.75\n}\n\
             rps_fractional: 100\n\
             eps: 2\n\
             named_metrics {\n  key: \"queue\"\n  value: 7\n}\n\
             application_utilization: 1.5\n"
        );
    });
}

/// A report `protoc` encodes, every field set, reads back field for field.
#[test]
fn protoc_encoded_report_reads_back() {
    let text = "cpu_utilization: 1.25\n\
                mem_utilization: 0.5\n\
                rps: 17\n\
                request_cost { key: \"bytes\" value: 4096 }\n\
                request_cost { key: \"rows\" value: 3 }\n\
                utilization { key: \"gpu\" value: 0.125 }\n\
                rps_fractional: 17.5\n\
                eps: 0.25\n\
                named_metrics { key: \"queue\" value: -2 }\n\
                application_utilization: 2.75\n";
    let bytes = protoc(
        &["--encode=xds.data.orca.v3.OrcaLoadReport"],
        text.as_bytes(),
    );
    let mut trailers = grpc_compio::metadata::MetadataMap::new();
    trailers.insert_bin(
        grpc_compio_orca::LOAD_REPORT_TRAILER,
        grpc_compio::metadata::MetadataValue::from_bytes(&bytes),
    );
    #[allow(deprecated)]
    let want = OrcaLoadReport {
        cpu_utilization: 1.25,
        mem_utilization: 0.5,
        rps: 17,
        request_cost: named(&[("bytes", 4096.0), ("rows", 3.0)]),
        utilization: named(&[("gpu", 0.125)]),
        rps_fractional: 17.5,
        eps: 0.25,
        named_metrics: named(&[("queue", -2.0)]),
        application_utilization: 2.75,
    };
    assert_eq!(load_report(&trailers).unwrap(), Some(want));
}

#[test]
fn out_of_band_reopens_a_stream_the_server_ends() {
    use grpc_compio_orca::pb::{OpenRcaService, OpenRcaServiceServer, OrcaLoadReportRequest};

    /// Sends one report numbered by the call, then ends the stream with OK.
    struct Short(Cell<u32>);

    impl OpenRcaService for Short {
        type StreamCoreMetricsStream =
            stream::Iter<std::vec::IntoIter<Result<OrcaLoadReport, Status>>>;

        async fn stream_core_metrics(
            &self,
            _request: Request<OrcaLoadReportRequest>,
        ) -> Result<Response<Self::StreamCoreMetricsStream>, Status> {
            let n = self.0.get() + 1;
            self.0.set(n);
            Ok(Response::new(stream::iter(vec![Ok(OrcaLoadReport {
                rps_fractional: f64::from(n),
                ..Default::default()
            })])))
        }
    }

    rt::test(|| async {
        let calls = Calls::default();
        let server = start(&calls, |mut s| {
            s.add_service(OpenRcaServiceServer::new(Short(Cell::new(0))))
        })
        .await;
        let watcher = OobWatcher::new(server.channel());
        let seen = Seen::default();
        let _listener = watcher.register(10 * MS, seen.listener());

        // A stream that ended cleanly after a report is opened again
        // without a backoff.
        seen.wait_for(2).await;
        assert_eq!(seen.0.borrow()[0].1.rps_fractional, 1.0);
        assert_eq!(seen.0.borrow()[1].1.rps_fractional, 2.0);
        let gap = seen.0.borrow()[1].0 - seen.0.borrow()[0].0;
        assert!(gap < 800 * MS, "{gap:?}");

        drop(watcher);
        server.shutdown().await;
    });
}

#[test]
fn public_types_format_and_clone() {
    use grpc_compio_orca::client::LoadReportHook;
    use grpc_compio_orca::pb::{OpenRcaService, OrcaLoadReportRequest};

    rt::test(|| async {
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let watcher = OobWatcher::new(channel);
        let listener = watcher.register(Duration::from_secs(1), |_| {});
        assert!(format!("{listener:?}").starts_with("OobListener"));
        drop(listener);
        drop(watcher);

        let hook = LoadReportHook::new(|_| {});
        assert!(format!("{hook:?}").starts_with("LoadReportHook"));
        let layer = LoadReportLayer::new(|_| {});
        assert!(format!("{:?}", layer.clone()).starts_with("LoadReportLayer"));

        let metrics = BackendMetrics::new(EchoServer::new(Recording));
        let copy = metrics.clone();
        let _: &EchoServer<Recording> = copy.inner();
        let debug = format!("{metrics:?}");
        assert!(debug.contains("BackendMetrics"), "{debug}");
        assert!(debug.contains("server_metrics: false"), "{debug}");

        let service = OrcaService::new(&ServerMetricRecorder::new());
        let request = Request::new(OrcaLoadReportRequest {
            report_interval: Some(Duration::from_secs(2).try_into().unwrap()),
            request_cost_names: Vec::new(),
        });
        let reports = service.stream_core_metrics(request).await.unwrap();
        let debug = format!("{:?}", reports.get_ref());
        assert!(debug.starts_with("ReportStream"), "{debug}");
        assert!(debug.contains("interval"), "{debug}");
    });
}
