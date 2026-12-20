//! The health service end to end: Check, List, Watch, updates from other
//! threads and cores, and the client helpers. Runs on compio and on
//! compio-sim.

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::codec::Streaming;
use grpc_compio::rt;
use grpc_compio::server::NamedService;
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Status};
use grpc_compio_health::pb::health_check_response::ServingStatus as Wire;
use grpc_compio_health::pb::{HealthCheckRequest, HealthCheckResponse, HealthListRequest};
use grpc_compio_health::{HealthClient, HealthReporter, ServingStatus, client};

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

    fn client(&self) -> HealthClient<Channel> {
        let endpoint = Endpoint::from_shared(format!("http://{}", self.addr)).unwrap();
        HealthClient::new(endpoint.connect_lazy())
    }
}

/// Serves `reporter`'s statuses on this core, on a free port.
async fn start(reporter: &HealthReporter) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let router = Server::builder().add_service(reporter.service().into_server());
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
}

fn req(service: &str) -> HealthCheckRequest {
    HealthCheckRequest {
        service: service.to_owned(),
    }
}

async fn check(client: &HealthClient<Channel>, service: &str) -> Result<Wire, Status> {
    client::check(client, service).await
}

async fn next(stream: &mut Streaming<HealthCheckResponse>) -> Wire {
    let message = rt::timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("a watch update in time")
        .expect("an OK stream")
        .expect("a message");
    Wire::try_from(message.status).unwrap()
}

struct Greeter;

impl NamedService for Greeter {
    const NAME: &'static str = "helloworld.Greeter";
}

#[test]
fn check_overall_and_named_services() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let server = start(&reporter).await;
        let client = server.client();

        // The whole server is serving from the start.
        assert_eq!(check(&client, "").await.unwrap(), Wire::Serving);

        // An unknown service is NOT_FOUND.
        let err = check(&client, "helloworld.Greeter").await.unwrap_err();
        assert_eq!(err.code(), Code::NotFound);

        reporter.set_serving::<Greeter>();
        assert_eq!(
            check(&client, "helloworld.Greeter").await.unwrap(),
            Wire::Serving
        );
        reporter.set_not_serving::<Greeter>();
        assert_eq!(
            check(&client, "helloworld.Greeter").await.unwrap(),
            Wire::NotServing
        );
        reporter.set_service_status("", ServingStatus::NotServing);
        assert_eq!(check(&client, "").await.unwrap(), Wire::NotServing);

        reporter.clear_service_status("helloworld.Greeter");
        let err = check(&client, "helloworld.Greeter").await.unwrap_err();
        assert_eq!(err.code(), Code::NotFound);

        server.shutdown().await;
    });
}

#[test]
fn list_reports_every_service() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        reporter.set_service_status("a", ServingStatus::Serving);
        reporter.set_service_status("b", ServingStatus::NotServing);
        let server = start(&reporter).await;
        let client = server.client();

        let list = client
            .list(HealthListRequest {})
            .await
            .unwrap()
            .into_inner();
        let mut statuses: Vec<_> = list
            .statuses
            .into_iter()
            .map(|(name, r)| (name, Wire::try_from(r.status).unwrap()))
            .collect();
        statuses.sort();
        assert_eq!(
            statuses,
            vec![
                (String::new(), Wire::Serving),
                ("a".to_owned(), Wire::Serving),
                ("b".to_owned(), Wire::NotServing),
            ]
        );

        // More than 100 services is RESOURCE_EXHAUSTED, as in grpc-go.
        for i in 0..100 {
            reporter.set_service_status(format!("s{i}"), ServingStatus::Serving);
        }
        let err = client.list(HealthListRequest {}).await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);

        server.shutdown().await;
    });
}

#[test]
fn watch_sends_current_status_then_changes() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        reporter.set_service_status("svc", ServingStatus::Unknown);
        let server = start(&reporter).await;
        let client = server.client();

        let mut overall = client.watch(req("")).await.unwrap().into_inner();
        assert_eq!(next(&mut overall).await, Wire::Serving);

        let mut watch = client.watch(req("svc")).await.unwrap().into_inner();
        assert_eq!(next(&mut watch).await, Wire::Unknown);

        reporter.set_service_status("svc", ServingStatus::NotServing);
        assert_eq!(next(&mut watch).await, Wire::NotServing);
        reporter.set_service_status("svc", ServingStatus::Serving);
        assert_eq!(next(&mut watch).await, Wire::Serving);

        // Setting the same status again sends nothing; the next change
        // comes through.
        reporter.set_service_status("svc", ServingStatus::Serving);
        reporter.set_service_status("", ServingStatus::NotServing);
        assert_eq!(next(&mut overall).await, Wire::NotServing);
        reporter.set_service_status("svc", ServingStatus::NotServing);
        assert_eq!(next(&mut watch).await, Wire::NotServing);

        // A cleared service reports SERVICE_UNKNOWN and the call goes on.
        reporter.clear_service_status("svc");
        assert_eq!(next(&mut watch).await, Wire::ServiceUnknown);
        reporter.set_service_status("svc", ServingStatus::Serving);
        assert_eq!(next(&mut watch).await, Wire::Serving);

        drop((overall, watch));
        server.shutdown().await;
    });
}

#[test]
fn watch_unknown_service_until_it_is_known() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let server = start(&reporter).await;
        let client = server.client();

        let mut watch = client.watch(req("later")).await.unwrap().into_inner();
        assert_eq!(next(&mut watch).await, Wire::ServiceUnknown);
        reporter.set_service_status("later", ServingStatus::Serving);
        assert_eq!(next(&mut watch).await, Wire::Serving);

        drop(watch);
        server.shutdown().await;
    });
}

#[test]
fn many_watchers_on_one_core() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let server = start(&reporter).await;
        let client = server.client();

        let mut watches = Vec::new();
        for _ in 0..8 {
            let mut watch = client.watch(req("")).await.unwrap().into_inner();
            assert_eq!(next(&mut watch).await, Wire::Serving);
            watches.push(watch);
        }
        reporter.set_service_status("", ServingStatus::NotServing);
        for watch in &mut watches {
            assert_eq!(next(watch).await, Wire::NotServing);
        }

        drop(watches);
        server.shutdown().await;
    });
}

#[test]
fn update_from_another_thread() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let server = start(&reporter).await;
        let client = server.client();

        let mut watch = client.watch(req("svc")).await.unwrap().into_inner();
        assert_eq!(next(&mut watch).await, Wire::ServiceUnknown);

        // The reporter is Send + Sync: another thread updates it.
        let remote = reporter.clone();
        let update = move || {
            std::thread::spawn(move || remote.set_service_status("svc", ServingStatus::Serving))
                .join()
                .unwrap()
        };
        // compio-sim does not simulate threads: the thread runs outside the
        // simulation, and is joined before the test goes on.
        #[cfg(not(compio_sim))]
        update();
        #[cfg(compio_sim)]
        compio_sim::outside_simulation(update);
        assert_eq!(next(&mut watch).await, Wire::Serving);
        assert_eq!(check(&client, "svc").await.unwrap(), Wire::Serving);

        drop(watch);
        server.shutdown().await;
    });
}

/// A thread that sets the status while the watcher is parked, so the wakeup
/// crosses threads (on compio-sim, an updater process: the wakeup crosses
/// runtimes).
#[test]
fn concurrent_update_wakes_a_parked_watcher() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let server = start(&reporter).await;
        let client = server.client();

        let mut watch = client.watch(req("")).await.unwrap().into_inner();
        assert_eq!(next(&mut watch).await, Wire::Serving);

        let remote = reporter.clone();
        #[cfg(not(compio_sim))]
        let thread = std::thread::spawn(move || {
            for status in [ServingStatus::NotServing, ServingStatus::Serving] {
                std::thread::sleep(Duration::from_millis(50));
                remote.set_service_status("", status);
            }
        });
        // On compio-sim the updater is a process of its own: its own
        // runtime, so the wakeup crosses runtimes.
        #[cfg(compio_sim)]
        compio_sim::process::spawn("updater", move || {
            let remote = remote.clone();
            async move {
                for status in [ServingStatus::NotServing, ServingStatus::Serving] {
                    rt::sleep(Duration::from_millis(50)).await;
                    remote.set_service_status("", status);
                }
            }
        });
        // Each change may be seen on its own or coalesced with the next, but
        // the last status always arrives.
        loop {
            if next(&mut watch).await == Wire::Serving {
                break;
            }
        }
        #[cfg(not(compio_sim))]
        thread.join().unwrap();

        drop(watch);
        server.shutdown().await;
    });
}

/// Two cores (two runtimes on two threads) serve one reporter, and see a
/// change made on a third thread. Real threads only.
#[cfg(not(compio_sim))]
#[test]
fn two_cores_share_one_reporter() {
    use std::sync::mpsc;

    let reporter = HealthReporter::new();
    let (addr_tx, addr_rx) = mpsc::channel();
    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    let other = {
        let reporter = reporter.clone();
        std::thread::spawn(move || {
            rt::block_on(async move {
                let server = start(&reporter).await;
                addr_tx.send(server.addr).unwrap();
                // Park until told to stop, without blocking the runtime.
                while stop_rx.try_recv().is_err() {
                    rt::sleep(Duration::from_millis(5)).await;
                }
                server.shutdown().await;
            })
        })
    };
    let other_addr = addr_rx.recv().unwrap();

    rt::test(|| {
        let reporter = reporter.clone();
        async move {
            let here = start(&reporter).await;
            let a = here.client();
            let endpoint = Endpoint::from_shared(format!("http://{other_addr}")).unwrap();
            let b = HealthClient::new(endpoint.connect_lazy());

            let mut wa = a.watch(req("svc")).await.unwrap().into_inner();
            let mut wb = b.watch(req("svc")).await.unwrap().into_inner();
            assert_eq!(next(&mut wa).await, Wire::ServiceUnknown);
            assert_eq!(next(&mut wb).await, Wire::ServiceUnknown);

            let remote = reporter.clone();
            std::thread::spawn(move || remote.set_service_status("svc", ServingStatus::Serving))
                .join()
                .unwrap();
            assert_eq!(next(&mut wa).await, Wire::Serving);
            assert_eq!(next(&mut wb).await, Wire::Serving);
            assert_eq!(check(&a, "svc").await.unwrap(), Wire::Serving);
            assert_eq!(check(&b, "svc").await.unwrap(), Wire::Serving);

            drop((wa, wb));
            here.shutdown().await;
        }
    });
    stop_tx.send(()).unwrap();
    other.join().unwrap();
}

/// Two servers on two simulated machines share one reporter and see a
/// change made by a thread outside the simulation (compio-sim's take on the
/// test above).
#[cfg(compio_sim)]
#[test]
fn two_machines_share_one_reporter() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        // The other server: a process on a machine of its own.
        let (addr, stop) = (
            std::rc::Rc::new(std::cell::Cell::new(None)),
            Trigger::default(),
        );
        compio_sim::process::spawn("other", {
            let (reporter, addr, stop) = (reporter.clone(), addr.clone(), stop.clone());
            move || {
                let (reporter, addr, stop) = (reporter.clone(), addr.clone(), stop.clone());
                async move {
                    let listener =
                        Listener::bind("0.0.0.0:50051".parse().unwrap(), ListenerOptions::new())
                            .await
                            .unwrap();
                    let ip = compio_sim::machine::current().unwrap().ip();
                    addr.set(Some(SocketAddr::new(ip, 50051)));
                    let router = Server::builder().add_service(reporter.service().into_server());
                    let _ = router.serve_with_listener(listener, stop.wait()).await;
                }
            }
        });
        let other_addr = loop {
            if let Some(addr) = addr.get() {
                break addr;
            }
            rt::sleep(Duration::from_millis(1)).await;
        };

        let here = start(&reporter).await;
        let a = here.client();
        let endpoint = Endpoint::from_shared(format!("http://{other_addr}")).unwrap();
        let b = HealthClient::new(endpoint.connect_lazy());
        let mut wa = a.watch(req("svc")).await.unwrap().into_inner();
        let mut wb = b.watch(req("svc")).await.unwrap().into_inner();
        assert_eq!(next(&mut wa).await, Wire::ServiceUnknown);
        assert_eq!(next(&mut wb).await, Wire::ServiceUnknown);

        let remote = reporter.clone();
        compio_sim::outside_simulation(move || {
            std::thread::spawn(move || remote.set_service_status("svc", ServingStatus::Serving))
                .join()
                .unwrap()
        });
        assert_eq!(next(&mut wa).await, Wire::Serving);
        assert_eq!(next(&mut wb).await, Wire::Serving);
        assert_eq!(check(&a, "svc").await.unwrap(), Wire::Serving);
        assert_eq!(check(&b, "svc").await.unwrap(), Wire::Serving);

        drop((wa, wb));
        here.shutdown().await;
        stop.fire();
    });
}

/// Two servers on one runtime, each with its own per-core service, as two
/// cores would have. Runs on compio-sim too.
#[test]
fn two_services_share_one_reporter() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        let one = start(&reporter).await;
        let two = start(&reporter).await;
        let (a, b) = (one.client(), two.client());

        let mut wa = a.watch(req("svc")).await.unwrap().into_inner();
        let mut wb = b.watch(req("svc")).await.unwrap().into_inner();
        assert_eq!(next(&mut wa).await, Wire::ServiceUnknown);
        assert_eq!(next(&mut wb).await, Wire::ServiceUnknown);

        reporter.set_service_status("svc", ServingStatus::NotServing);
        assert_eq!(next(&mut wa).await, Wire::NotServing);
        assert_eq!(next(&mut wb).await, Wire::NotServing);
        assert_eq!(check(&b, "svc").await.unwrap(), Wire::NotServing);

        drop((wa, wb));
        one.shutdown().await;
        two.shutdown().await;
    });
}

#[test]
fn shutdown_and_resume() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        reporter.set_service_status("svc", ServingStatus::Serving);
        let server = start(&reporter).await;
        let client = server.client();

        reporter.shutdown();
        assert_eq!(check(&client, "").await.unwrap(), Wire::NotServing);
        assert_eq!(check(&client, "svc").await.unwrap(), Wire::NotServing);
        // Updates are ignored while shut down.
        reporter.set_service_status("svc", ServingStatus::Serving);
        assert_eq!(
            reporter.service_status("svc"),
            Some(ServingStatus::NotServing)
        );

        reporter.resume();
        assert_eq!(check(&client, "svc").await.unwrap(), Wire::Serving);
        assert_eq!(check(&client, "").await.unwrap(), Wire::Serving);

        server.shutdown().await;
    });
}

#[test]
fn wait_until_serving_returns_once_serving() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        reporter.set_service_status("svc", ServingStatus::NotServing);
        let server = start(&reporter).await;
        let client = server.client();

        let setter = {
            let reporter = reporter.clone();
            rt::spawn(async move {
                rt::sleep(Duration::from_millis(100)).await;
                reporter.set_service_status("svc", ServingStatus::Serving);
            })
        };
        rt::timeout(
            Duration::from_secs(5),
            client::wait_until_serving(&client, "svc"),
        )
        .await
        .expect("serving in time")
        .unwrap();
        setter.await.unwrap();

        server.shutdown().await;
    });
}

#[test]
fn health_reporter_pairs_a_reporter_with_a_server() {
    rt::test(|| async {
        let (reporter, server) = grpc_compio_health::health_reporter();
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let serving = rt::spawn(
            Server::builder()
                .add_service(server)
                .serve_with_listener(listener, stop.clone().wait()),
        );
        let running = Running {
            addr,
            stop,
            serving,
        };
        reporter.set_serving::<Greeter>();
        let client = running.client();
        assert_eq!(check(&client, Greeter::NAME).await.unwrap(), Wire::Serving);
        running.shutdown().await;
    });
}

/// `wait_until_serving` fails with UNAVAILABLE when the server ends the
/// watch with OK before reporting the service serving.
#[test]
fn wait_until_serving_fails_when_the_watch_ends() {
    use futures_util::stream;
    use grpc_compio::{Request, Response};
    use grpc_compio_health::pb::HealthListResponse;
    use grpc_compio_health::{Health, HealthServer};

    /// Answers one NOT_SERVING update, then ends the watch.
    struct EndsWatch;

    impl Health for EndsWatch {
        async fn check(
            &self,
            _request: Request<HealthCheckRequest>,
        ) -> Result<Response<HealthCheckResponse>, Status> {
            Err(Status::unimplemented("check"))
        }

        async fn list(
            &self,
            _request: Request<HealthListRequest>,
        ) -> Result<Response<HealthListResponse>, Status> {
            Err(Status::unimplemented("list"))
        }

        type WatchStream = stream::Iter<std::vec::IntoIter<Result<HealthCheckResponse, Status>>>;

        async fn watch(
            &self,
            _request: Request<HealthCheckRequest>,
        ) -> Result<Response<Self::WatchStream>, Status> {
            Ok(Response::new(stream::iter(vec![Ok(HealthCheckResponse {
                status: Wire::NotServing as i32,
            })])))
        }
    }

    rt::test(|| async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let serving = rt::spawn(
            Server::builder()
                .add_service(HealthServer::new(EndsWatch))
                .serve_with_listener(listener, stop.clone().wait()),
        );
        let server = Running {
            addr,
            stop,
            serving,
        };
        let err = client::wait_until_serving(&server.client(), "svc")
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(err.message(), "health watch ended");
        server.shutdown().await;
    });
}

/// Edits that change nothing, the statuses' names, and the services'
/// `Debug` output.
#[test]
fn no_op_edits_names_and_formatting() {
    use grpc_compio::Request;
    use grpc_compio_health::{Health, HealthService};

    rt::test(|| async {
        let reporter = HealthReporter::new();
        reporter.set_service_status("svc", ServingStatus::Serving);
        // Clearing a service that isn't there, and marking every service
        // with the status they all have, change nothing.
        reporter.clear_service_status("missing");
        reporter.resume();
        reporter.shutdown();
        reporter.shutdown();
        assert_eq!(
            reporter.service_status("svc"),
            Some(ServingStatus::NotServing)
        );

        assert_eq!(ServingStatus::Unknown.to_string(), "Unknown");
        assert_eq!(ServingStatus::Serving.to_string(), "Serving");
        assert_eq!(ServingStatus::NotServing.to_string(), "NotServing");

        let service = HealthService::from_health_reporter(reporter.clone());
        assert!(format!("{service:?}").starts_with("HealthService"));
        let watch = service.watch(Request::new(req("svc"))).await.unwrap();
        let debug = format!("{:?}", watch.get_ref());
        assert!(debug.starts_with("WatchStream"), "{debug}");
        assert!(debug.contains("\"svc\""), "{debug}");
    });
}
