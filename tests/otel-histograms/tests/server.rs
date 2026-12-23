//! `OtelObserver`: A66's server metrics for each kind of call, and for calls
//! that fail, run past their deadline or are cancelled. Runs on compio and
//! on compio-sim.

#[path = "../../../crates/grpc-compio-otel/tests/common/mod.rs"]
mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::server::{LoadShed, Server};
use grpc_compio::{Code, Request, rt};
use grpc_compio_otel::OtelObserver;

const STARTED: &str = "grpc.server.call.started";
const DURATION: &str = "grpc.server.call.duration";
const SENT: &str = "grpc.server.call.sent_total_compressed_message_size";
const RCVD: &str = "grpc.server.call.rcvd_total_compressed_message_size";

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

async fn serve(metrics: &Metrics, server: Server) -> Running {
    start(server.observer(OtelObserver::new(metrics.provider()))).await
}

fn method(name: &str) -> (&'static str, &str) {
    ("grpc.method", name)
}

fn status(name: &str) -> (&'static str, &str) {
    ("grpc.status", name)
}

/// Waits until the counter `name` with `attributes` reaches `at_least`:
/// a state the server reports, not a guess at how long it takes to get
/// there on a loaded machine.
async fn until(metrics: &Metrics, name: &str, attributes: &[(&str, &str)], at_least: u64) {
    rt::timeout(Duration::from_secs(30), async {
        while metrics.counter(name, attributes) < at_least {
            rt::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name} {attributes:?} never reached {at_least}"));
}

#[test]
fn unary_ok_and_error() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
        for i in 0..3 {
            c.unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
        }
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        let echo = [method("test.Svc/Echo"), status("OK")];
        let fail = [method("test.Svc/Fail"), status("INVALID_ARGUMENT")];
        assert_eq!(metrics.settle(DURATION, &echo, 3).await.0, 3);
        assert_eq!(metrics.settle(DURATION, &fail, 1).await.0, 1);
        assert_eq!(metrics.counter(STARTED, &[method("test.Svc/Echo")]), 3);
        assert_eq!(metrics.counter(STARTED, &[method("test.Svc/Fail")]), 1);
        // Started has only the method; the others add the status.
        for p in metrics.points(STARTED) {
            assert_eq!(p.attributes.len(), 1, "{p:?}");
        }
        // Bytes on the wire: `value: 0` encodes to nothing, 1 and 2 to two
        // bytes each; Fail sends nothing back.
        assert_eq!(metrics.histogram(RCVD, &echo), (3, 4.0));
        assert_eq!(metrics.histogram(SENT, &echo), (3, 4.0));
        assert_eq!(metrics.histogram(RCVD, &fail), (1, 2.0));
        assert_eq!(metrics.histogram(SENT, &fail), (1, 0.0));
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn every_call_kind() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
        let input = futures_util::stream::iter((1..=10).map(num));
        c.client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        let resp = c
            .server_streaming(Request::new(num(3)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().count().await, 3);
        let input = futures_util::stream::iter((1..=5).map(num));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().count().await, 5);

        for (name, received, sent) in [
            // Two bytes per non-zero message: ten in, the sum 55 out; 3 in,
            // 0, 1, 2 out; five in, five doubled out.
            ("test.Svc/Sum", 20.0, 2.0),
            ("test.Svc/Count", 2.0, 4.0),
            ("test.Svc/Double", 10.0, 10.0),
        ] {
            let attrs = [method(name), status("OK")];
            metrics.settle(DURATION, &attrs, 1).await;
            assert_eq!(metrics.counter(STARTED, &[method(name)]), 1, "{name}");
            assert_eq!(metrics.histogram(RCVD, &attrs), (1, received), "{name}");
            assert_eq!(metrics.histogram(SENT, &attrs), (1, sent), "{name}");
        }
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn unimplemented_method() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Nope", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        // Not a registered method: recorded as `other` (gRFC A66).
        let attrs = [method("other"), status("UNIMPLEMENTED")];
        assert_eq!(metrics.settle(DURATION, &attrs, 1).await.0, 1);
        assert_eq!(metrics.counter(STARTED, &[method("other")]), 1);
        assert!(
            metrics
                .matching(STARTED, &[method("test.Svc/Nope")])
                .is_empty()
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = serve(
            &metrics,
            Server::builder().timeout(Duration::from_millis(50)),
        )
        .await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let attrs = [method("test.Svc/Sleep"), status("DEADLINE_EXCEEDED")];
        let (count, seconds) = metrics.settle(DURATION, &attrs, 1).await;
        assert_eq!(count, 1);
        assert!(seconds >= 0.05, "{seconds}");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn cancelled_by_the_client() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        drop(s);
        let attrs = [method("test.Svc/Forever"), status("CANCELLED")];
        assert_eq!(metrics.settle(DURATION, &attrs, 1).await.0, 1);
        assert_eq!(metrics.counter(STARTED, &[method("test.Svc/Forever")]), 1);
        assert_eq!(metrics.histogram(SENT, &attrs).0, 1);
        assert_eq!(metrics.histogram(RCVD, &attrs).0, 1);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn record_all_methods_names_unregistered_ones() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let observer = OtelObserver::new(metrics.provider()).record_all_methods(true);
        let server = start(Server::builder().observer(observer)).await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Nope", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        let attrs = [method("test.Svc/Nope"), status("UNIMPLEMENTED")];
        assert_eq!(metrics.settle(DURATION, &attrs, 1).await.0, 1);
        c.inner().close();
        server.shutdown().await;
    });
}

/// Every instrument has A66's unit, and the attributes it names.
#[test]
fn units_and_attributes() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = serve(&metrics, Server::builder()).await;
        let c = client(server.addr);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let echo = [method("test.Svc/Echo"), status("OK")];
        metrics.settle(DURATION, &echo, 1).await;
        assert_eq!(metrics.unit(STARTED), "{call}");
        assert_eq!(metrics.unit(DURATION), "s");
        assert_eq!(metrics.unit(SENT), "By");
        assert_eq!(metrics.unit(RCVD), "By");
        let keys = |name| -> Vec<Vec<String>> {
            metrics
                .points(name)
                .into_iter()
                .map(|p| p.attributes.into_iter().map(|(k, _)| k).collect())
                .collect()
        };
        assert_eq!(keys(STARTED), [["grpc.method"]]);
        for name in [DURATION, SENT, RCVD] {
            assert_eq!(keys(name), [["grpc.method", "grpc.status"]], "{name}");
        }
        c.inner().close();
        server.shutdown().await;
    });
}

/// With compression, the sizes are the compressed bytes.
#[test]
fn sizes_are_compressed_bytes() {
    use grpc_compio::codec::CompressionEncoding;

    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = serve(&metrics, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let c = Client::new(endpoint.connect_lazy())
            .send_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Gzip);
        // 2000 messages of 2 bytes, or ~4 kB; the server's sum comes back.
        let input = futures_util::stream::iter((0..2000).map(|_| num(1)));
        c.client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        let attrs = [method("test.Svc/Sum"), status("OK")];
        metrics.settle(DURATION, &attrs, 1).await;
        let (_, rcvd) = metrics.histogram(RCVD, &attrs);
        // Each compressed message is bigger than its two bytes (gzip's
        // header), so a total over 4000 shows these are compressed sizes.
        assert!(rcvd > 4000.0, "{rcvd}");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn overload_protection_is_counted() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = Server::builder()
            .timeout(Duration::from_secs(30))
            .max_connections(1)
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(1);
        let server = serve(&metrics, server).await;
        let c = client(server.addr);
        // Holds the connection's only slot until its own 2 s deadline ends
        // it: room for the steps below on a loaded machine. The queued call
        // waits behind it, well within the server's 30 s timeout.
        let sleeping = {
            let c = c.clone();
            rt::spawn(async move {
                let mut req = Request::new(num(0));
                req.set_timeout(Duration::from_secs(2));
                c.unary(req, "/test.Svc/Sleep", Codec::default()).await
            })
        };
        until(&metrics, STARTED, &[method("test.Svc/Sleep")], 1).await;
        // Waits behind it, then runs.
        let queued = {
            let c = c.clone();
            rt::spawn(async move {
                c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                    .await
            })
        };
        until(&metrics, "grpc_compio.server.call.queued", &[], 1).await;
        // Finds the queue full.
        let shed = c
            .unary(Request::new(num(2)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(shed.code(), Code::ResourceExhausted);
        // A second connection is refused.
        let other = client(server.addr);
        let refused = rt::timeout(
            Duration::from_secs(5),
            other.unary(Request::new(num(3)), "/test.Svc/Echo", Codec::default()),
        )
        .await
        .expect("the refused call fails")
        .unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable);

        assert_eq!(
            sleeping.await.unwrap().unwrap_err().code(),
            Code::DeadlineExceeded
        );
        assert_eq!(queued.await.unwrap().unwrap().into_inner(), num(1));
        assert!(metrics.counter("grpc_compio.server.connection.refused", &[]) >= 1);
        assert_eq!(metrics.counter("grpc_compio.server.call.queued", &[]), 1);
        assert_eq!(metrics.counter("grpc_compio.server.call.shed", &[]), 1);
        assert_eq!(metrics.unit("grpc_compio.server.call.shed"), "{call}");
        // The shed call is an A66 call like any other.
        let attrs = [method("test.Svc/Echo"), status("RESOURCE_EXHAUSTED")];
        assert_eq!(metrics.settle(DURATION, &attrs, 1).await.0, 1);
        c.inner().close();
        other.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn queued_calls_the_client_cancels_are_counted() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        let server = Server::builder()
            .timeout(Duration::from_secs(30))
            .concurrency_limit_per_connection(1);
        let server = serve(&metrics, server).await;
        let c = client(server.addr);
        // Holds the connection's only slot until its own 2 s deadline.
        let sleeping = {
            let c = c.clone();
            rt::spawn(async move {
                let mut req = Request::new(num(0));
                req.set_timeout(Duration::from_secs(2));
                c.unary(req, "/test.Svc/Sleep", Codec::default()).await
            })
        };
        until(&metrics, STARTED, &[method("test.Svc/Sleep")], 1).await;
        // Waits behind it; once the server has queued it, the client drops
        // it, which resets it.
        let mut waiting = {
            let c = c.clone();
            rt::spawn(async move {
                c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                    .await
            })
        };
        until(&metrics, "grpc_compio.server.call.queued", &[], 1).await;
        assert!(
            futures_util::FutureExt::now_or_never(&mut waiting).is_none(),
            "the queued call was still waiting"
        );
        drop(waiting);
        let cancelled = "grpc_compio.server.call.queued_cancelled";
        until(&metrics, cancelled, &[], 1).await;
        assert_eq!(metrics.counter(cancelled, &[]), 1);
        assert_eq!(metrics.unit(cancelled), "{call}");
        assert_eq!(metrics.counter("grpc_compio.server.call.queued", &[]), 1);
        assert_eq!(
            sleeping.await.unwrap().unwrap_err().code(),
            Code::DeadlineExceeded
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn calls_past_the_memory_budget_are_counted() {
    rt::test(|| async {
        let metrics = Metrics::shared();
        // A budget of nothing sheds every call.
        let shed = LoadShed::new().max_buffered_bytes(0);
        let server = serve(&metrics, Server::builder().load_shed(shed)).await;
        let c = client(server.addr);
        let shed = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(shed.code(), Code::ResourceExhausted);
        let budget = "grpc_compio.server.call.over_memory_budget";
        assert_eq!(metrics.counter(budget, &[]), 1);
        assert_eq!(metrics.unit(budget), "{call}");
        assert_eq!(metrics.counter("grpc_compio.server.call.shed", &[]), 0);
        c.inner().close();
        server.shutdown().await;
    });
}

/// A server observer records every status by its gRPC name, and ignores
/// the client-only span events. `Probe` wraps it: for each call, it starts
/// one extra server span per code and ends it with that code.
#[test]
fn every_status_code_by_name_and_client_events_ignored() {
    use grpc_compio::Status;
    use grpc_compio::client::RetryStats;
    use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
    use grpc_compio_otel::OtelSpan;

    struct Probe(OtelObserver);

    impl CallObserver for Probe {
        type Span = OtelSpan;

        fn on_start(&self, call: &CallInfo<'_>) -> OtelSpan {
            for n in 0..17 {
                let span = self.0.on_start(call);
                span.on_locality("ignored");
                span.on_attempt_end(&Status::ok(""));
                span.on_retry_stats(RetryStats::default());
                span.on_end(&Status::new(Code::from(n), ""), Duration::from_millis(1));
            }
            self.0.on_start(call)
        }

        fn on_overload(&self, event: OverloadEvent) {
            self.0.on_overload(event);
        }
    }

    rt::test(|| async {
        let metrics = Metrics::shared();
        let observer = OtelObserver::new(metrics.provider());
        assert_eq!(observer.target(), None);
        let debug = format!("{observer:?}");
        assert!(debug.starts_with("OtelObserver"), "{debug}");
        let server = start(Server::builder().observer(Probe(observer))).await;
        let c = client(server.addr);
        c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        for name in [
            "OK",
            "CANCELLED",
            "UNKNOWN",
            "INVALID_ARGUMENT",
            "DEADLINE_EXCEEDED",
            "NOT_FOUND",
            "ALREADY_EXISTS",
            "PERMISSION_DENIED",
            "RESOURCE_EXHAUSTED",
            "FAILED_PRECONDITION",
            "ABORTED",
            "OUT_OF_RANGE",
            "UNIMPLEMENTED",
            "INTERNAL",
            "UNAVAILABLE",
            "DATA_LOSS",
            "UNAUTHENTICATED",
        ] {
            let (n, _) = metrics.histogram(DURATION, &[status(name)]);
            assert!(n >= 1, "{name}");
        }
        c.inner().close();
        server.shutdown().await;

        // A client observer has no overload counters: an event changes
        // nothing.
        let client_observer = OtelObserver::client(metrics.provider(), "dns:///x");
        client_observer.on_overload(OverloadEvent::CallShed { peer: None });
        assert!(
            metrics
                .points("grpc_compio.server.call.shed")
                .iter()
                .all(|p| p.value == 0)
        );
    });
}
