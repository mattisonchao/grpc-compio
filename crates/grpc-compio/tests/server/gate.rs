//! The connection gate: deciding per connection whether and how to serve it,
//! filtering its calls, and draining it.

use crate::common;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::__internal::CallFilter;
use grpc_compio::server::__internal::{Admission, Drain};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{IncomingCall, IncomingConnection, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// `Echo` answers at once; `Sleep` answers after `value` milliseconds,
/// counting the sleeps that have started.
#[derive(Clone, Default)]
struct Svc {
    sleeping: Rc<Cell<u32>>,
}

impl Svc {
    /// Waits until `n` sleeps have started: the call reached its handler.
    async fn sleeping(&self, n: u32) {
        while self.sleeping.get() < n {
            rt::sleep(Duration::from_millis(1)).await;
        }
    }
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let sleep = call.path() == "/test.Svc/Sleep";
        let sleeping = self.sleeping.clone();
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Num>| async move {
                let n = req.into_inner();
                if sleep {
                    sleeping.set(sleeping.get() + 1);
                    rt::sleep(Duration::from_millis(n.value as u64)).await;
                }
                Ok(Response::new(n))
            })
            .await
    }
}

fn channel(addr: std::net::SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy()
}

/// Waits until `channel` has seen its connection close.
async fn disconnected(channel: &Channel) {
    // Slack for a loaded machine.
    let until = rt::now() + Duration::from_secs(30);
    while channel.is_connected() && rt::now() < until {
        rt::sleep(Duration::from_millis(10)).await;
    }
    assert!(!channel.is_connected(), "the drained connection closes");
}

async fn call(channel: &Channel, method: &str, value: i64) -> Result<i64, Status> {
    Client::new(channel.clone())
        .unary(Request::new(Num { value }), method, Codec::default())
        .await
        .map(|r| r.into_inner().value)
}

#[test]
fn a_refused_connection_never_serves() {
    rt::test(|| async {
        let seen = Rc::new(Cell::new(0));
        let gate = {
            let seen = seen.clone();
            move |conn: &IncomingConnection| {
                seen.set(seen.get() + 1);
                assert!(conn.local_addr().is_some() && conn.remote_addr().is_some());
                Admission::refuse()
            }
        };
        let server = start(Svc::default(), Server::builder().connection_gate(gate)).await;
        let err = call(&channel(server.addr), "/test.Svc/Echo", 1)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert!(seen.get() >= 1);
        server.shutdown().await;
    });
}

/// Records the status of every call it sees end.
#[derive(Clone, Default)]
struct Statuses(Rc<RefCell<Vec<Code>>>);

impl CallObserver for Statuses {
    type Span = Statuses;

    fn on_start(&self, _call: &CallInfo<'_>) -> Self::Span {
        self.clone()
    }
}

impl CallSpan for Statuses {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.0.borrow_mut().push(status.code());
    }
}

#[test]
fn the_call_filter_decides_before_the_handler() {
    rt::test(|| async {
        let filter: Rc<dyn CallFilter> = Rc::new(|call: &IncomingCall<'_>| {
            assert!(call.remote_addr().is_some());
            assert!(call.authority().is_some());
            match call.headers().get("x-allow") {
                Some(_) if call.path() == "/test.Svc/Echo" => Ok(()),
                _ => Err(Status::unavailable("no route")),
            }
        });
        let statuses = Statuses::default();
        let server = start(
            Svc::default(),
            Server::builder()
                .observer(statuses.clone())
                .connection_gate(move |_: &IncomingConnection| {
                    Admission::serve().call_filter(filter.clone())
                }),
        )
        .await;
        let channel = channel(server.addr);
        let mut allowed = Request::new(Num { value: 5 });
        allowed
            .metadata_mut()
            .insert("x-allow", "1".parse().unwrap());
        let got = Client::new(channel.clone())
            .unary(allowed, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(got.into_inner().value, 5);
        let err = call(&channel, "/test.Svc/Echo", 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(err.message(), "no route");
        server.shutdown().await;
        assert_eq!(*statuses.0.borrow(), [Code::Ok, Code::Unavailable]);
    });
}

/// A gate that hands out the current drain, and counts connections.
#[derive(Clone, Default)]
struct Generations {
    drain: Rc<RefCell<Drain>>,
    admitted: Rc<Cell<u32>>,
}

impl Generations {
    fn gate(&self) -> impl Fn(&IncomingConnection) -> Admission + 'static {
        let this = self.clone();
        move |_| {
            this.admitted.set(this.admitted.get() + 1);
            Admission::serve().drain_on(&this.drain.borrow())
        }
    }

    /// Drains the connections admitted so far; later ones get a new drain.
    fn replace(&self, grace: Option<Duration>) {
        let old = self.drain.replace(Drain::new());
        old.fire(grace);
    }
}

#[test]
fn a_drained_connection_finishes_its_calls_and_new_calls_reconnect() {
    rt::test(|| async {
        let generations = Generations::default();
        let svc = Svc::default();
        let server = start(
            svc.clone(),
            Server::builder().connection_gate(generations.gate()),
        )
        .await;
        let channel = channel(server.addr);
        assert_eq!(call(&channel, "/test.Svc/Echo", 1).await.unwrap(), 1);
        assert_eq!(generations.admitted.get(), 1);
        let slow = {
            let channel = channel.clone();
            rt::spawn(async move { call(&channel, "/test.Svc/Sleep", 500).await })
        };
        // Drained once the call is in flight, not after a guess at how long
        // it takes to get there.
        svc.sleeping(1).await;
        generations.replace(None);
        rt::sleep(Duration::from_millis(50)).await;
        // The call in flight finishes on the drained connection.
        assert_eq!(slow.await.unwrap().unwrap(), 500);
        disconnected(&channel).await;
        // New calls go over a new connection.
        assert_eq!(call(&channel, "/test.Svc/Echo", 2).await.unwrap(), 2);
        assert_eq!(generations.admitted.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn a_drain_grace_cuts_long_calls_short() {
    rt::test(|| async {
        let generations = Generations::default();
        let svc = Svc::default();
        let server = start(
            svc.clone(),
            Server::builder().connection_gate(generations.gate()),
        )
        .await;
        let channel = channel(server.addr);
        let slow = {
            let channel = channel.clone();
            rt::spawn(async move { call(&channel, "/test.Svc/Sleep", 60_000).await })
        };
        // Drained once the call is in flight: a call that reached the
        // connection after its GOAWAY would go to a new one instead.
        svc.sleeping(1).await;
        generations.replace(Some(Duration::from_millis(100)));
        // Far below the call's 60 s, with slack for a loaded machine.
        let err = rt::timeout(Duration::from_secs(30), slow)
            .await
            .expect("cut short by the grace")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        disconnected(&channel).await;
        assert_eq!(call(&channel, "/test.Svc/Echo", 3).await.unwrap(), 3);
        server.shutdown().await;
    });
}
