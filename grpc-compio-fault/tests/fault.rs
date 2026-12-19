//! Fault injection end to end: delays, aborts, header-driven faults,
//! percentages, the deadline and max_active_faults, on a real server.
//! Runs on compio and under the deterministic runtime.

use std::cell::Cell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status, rt};
use grpc_compio_fault::{
    ABORT_GRPC_HEADER, AbortSource, DELAY_HEADER, DelaySource, FaultAbort, FaultChannel,
    FaultConfig, FaultDelay, FaultInjector, FractionalPercent,
};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Echoes, counting the calls that reach it; `/test.Svc/Slow` takes 1 s.
struct Svc(Rc<Cell<u32>>);

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        self.0.set(self.0.get() + 1);
        let slow = call.method() == "/test.Svc/Slow";
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Num>| async move {
                if slow {
                    rt::sleep(Duration::from_secs(1)).await;
                }
                Ok(Response::new(req.into_inner()))
            })
            .await
    }
}

#[derive(Clone, Default)]
struct Stop(Rc<std::cell::RefCell<(bool, Option<Waker>)>>);

impl Stop {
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
    reached: Rc<Cell<u32>>,
    stop: Stop,
}

async fn start() -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let reached = Rc::new(Cell::new(0));
    let stop = Stop::default();
    let router = Server::builder().add_service(Svc(reached.clone()));
    rt::spawn(router.serve_with_listener(listener, stop.clone().wait())).detach();
    Running {
        addr,
        reached,
        stop,
    }
}

fn client(server: &Running, config: FaultConfig) -> Client<FaultChannel<Channel>> {
    let channel = Endpoint::from_shared(format!("http://{}", server.addr))
        .unwrap()
        .connect_lazy();
    Client::new(FaultChannel::new(channel, FaultInjector::new(config)))
}

async fn echo(c: &Client<FaultChannel<Channel>>, request: Request<Num>) -> Result<i64, Status> {
    c.unary(request, "/test.Svc/Echo", Codec::default())
        .await
        .map(|r| r.into_inner().value)
}

fn delay(source: DelaySource, percent: u32) -> Option<FaultDelay> {
    Some(FaultDelay {
        source,
        percentage: FractionalPercent::percent(percent),
    })
}

fn abort(source: AbortSource, percent: u32) -> Option<FaultAbort> {
    Some(FaultAbort {
        source,
        percentage: FractionalPercent::percent(percent),
    })
}

#[test]
fn fixed_delay() {
    rt::test(|| async {
        let server = start().await;
        let c = client(
            &server,
            FaultConfig {
                delay: delay(DelaySource::Fixed(Duration::from_millis(300)), 100),
                ..FaultConfig::default()
            },
        );
        let started = rt::now();
        assert_eq!(echo(&c, Request::new(Num { value: 4 })).await.unwrap(), 4);
        assert!(rt::now() - started >= Duration::from_millis(300));
        assert_eq!(server.reached.get(), 1);
        assert_eq!(c.inner().injector().active(), 0, "ended with the call");
        server.stop.fire();
    });
}

#[test]
fn abort_never_reaches_the_server() {
    rt::test(|| async {
        let server = start().await;
        let c = client(
            &server,
            FaultConfig {
                abort: abort(AbortSource::Http(503), 100),
                ..FaultConfig::default()
            },
        );
        let err = echo(&c, Request::new(Num { value: 1 })).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(server.reached.get(), 0);
        server.stop.fire();
    });
}

#[test]
fn header_driven_faults() {
    rt::test(|| async {
        let server = start().await;
        let c = client(
            &server,
            FaultConfig {
                delay: delay(DelaySource::Header, 100),
                abort: abort(AbortSource::Header, 100),
                max_active_faults: None,
            },
        );
        // No headers: no fault.
        assert_eq!(echo(&c, Request::new(Num { value: 1 })).await.unwrap(), 1);
        let mut request = Request::new(Num { value: 2 });
        request
            .metadata_mut()
            .insert(DELAY_HEADER, MetadataValue::from_static("200"));
        request
            .metadata_mut()
            .insert(ABORT_GRPC_HEADER, MetadataValue::from_static("8"));
        let started = rt::now();
        let err = echo(&c, request).await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(
            rt::now() - started >= Duration::from_millis(200),
            "delayed, then aborted"
        );
        assert_eq!(server.reached.get(), 1);
        server.stop.fire();
    });
}

#[test]
fn delay_counts_toward_the_deadline() {
    rt::test(|| async {
        let server = start().await;
        let c = client(
            &server,
            FaultConfig {
                delay: delay(DelaySource::Fixed(Duration::from_millis(400)), 100),
                ..FaultConfig::default()
            },
        );
        // Shorter than the delay: fails at the deadline, never sent.
        let mut request = Request::new(Num { value: 1 });
        request.set_timeout(Duration::from_millis(100));
        let started = rt::now();
        let err = echo(&c, request).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        let took = rt::now() - started;
        assert!(
            took >= Duration::from_millis(100) && took < Duration::from_millis(400),
            "{took:?}"
        );
        assert_eq!(server.reached.get(), 0);
        // Longer than the delay: what is left is the call's timeout, so a
        // 1 s handler after a 400 ms delay misses a 1.2 s deadline.
        let mut request = Request::new(Num { value: 1 });
        request.set_timeout(Duration::from_millis(1200));
        let err = c
            .unary(request, "/test.Svc/Slow", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert_eq!(server.reached.get(), 1);
        server.stop.fire();
    });
}

#[test]
fn percentage_picks_a_share_of_calls() {
    rt::test(|| async {
        let server = start().await;
        let c = client(
            &server,
            FaultConfig {
                abort: abort(AbortSource::Grpc(Code::Aborted), 30),
                ..FaultConfig::default()
            },
        );
        let mut aborted = 0;
        for i in 0..400 {
            if echo(&c, Request::new(Num { value: i })).await.is_err() {
                aborted += 1;
            }
        }
        assert!((70..=170).contains(&aborted), "{aborted} of 400 at 30%");
        assert_eq!(server.reached.get(), 400 - aborted);
        server.stop.fire();
    });
}

#[test]
fn max_active_faults() {
    rt::test(|| async {
        let server = start().await;
        let c = client(
            &server,
            FaultConfig {
                delay: delay(DelaySource::Fixed(Duration::from_millis(300)), 100),
                abort: None,
                max_active_faults: Some(2),
            },
        );
        let started = rt::now();
        let calls: Vec<_> = (0..5)
            .map(|i| {
                let c = c.clone();
                rt::spawn(async move {
                    echo(&c, Request::new(Num { value: i })).await.unwrap();
                    rt::now()
                })
            })
            .collect();
        let mut delayed = 0;
        for call in calls {
            if call.await.unwrap() - started >= Duration::from_millis(300) {
                delayed += 1;
            }
        }
        assert_eq!(delayed, 2, "only two faults at once");
        assert_eq!(c.inner().injector().active(), 0);
        server.stop.fire();
    });
}
