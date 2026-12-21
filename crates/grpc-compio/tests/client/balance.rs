//! Balanced channels against several servers: round_robin, pick_first,
//! resolver updates, failures, deadlines and wait-for-ready.

use crate::common;

use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::Duration;

use common::{Refusing, Trigger};
use grpc_compio::ConnectivityState;
use grpc_compio::client::lb::{Backend, PickInfo, Picker, Policy};
use grpc_compio::client::resolver::{ManualResolver, StaticResolver};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Request, Response, Status};

mod connectivity;
mod manual;
mod pickers;
mod policies;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Answers with its own id.
#[derive(Clone)]
struct Who(i64);

impl NamedService for Who {
    const NAME: &'static str = "test.Who";
}

impl Service for Who {
    async fn call(&self, call: Call) -> Status {
        let id = self.0;
        Grpc::new(Codec::default())
            .unary(call, move |_req| async move {
                Ok(Response::new(Num { value: id }))
            })
            .await
    }
}

/// A running backend.
struct TestServer {
    addr: SocketAddr,
    stop: Trigger,
    /// Its serving.
    serving: Pin<Box<dyn Future<Output = Result<(), Error>>>>,
}

impl TestServer {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap();
    }
}

/// Where backend `id` listens: any free loopback port.
fn listen_addr(id: i64) -> SocketAddr {
    let _ = id;
    "127.0.0.1:0".parse().unwrap()
}

/// Starts backend `id` on `addr`.
async fn serve(id: i64, addr: SocketAddr) -> TestServer {
    serve_on(id, common::rebind(addr).await)
}

/// Serves backend `id` on `listener`, with the test.
fn serve_on(id: i64, listener: grpc_compio::server::Listener) -> TestServer {
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = Server::builder();
    let serving = server
        .add_service(Who(id))
        .serve_with_listener(listener, stop.clone().wait());
    let serving = rt::spawn(serving);
    TestServer {
        addr,
        stop,
        serving: Box::pin(async move { serving.await.unwrap() }),
    }
}

async fn backend(id: i64) -> TestServer {
    serve(id, listen_addr(id)).await
}

/// A loopback port the test keeps to itself on compio, so it can stop a
/// backend and start it again there (#138). A socket bound with
/// `SO_REUSEPORT` that never listens holds the port: backends that also set
/// the option serve on it next to the holder, and while none does, dials are
/// refused and no other test (none of them sets the option on that port)
/// can bind it. Freeing the port instead let another test take it between
/// the stop and the start.
struct HeldPort {
    addr: SocketAddr,
    _holder: socket2::Socket,
}

impl HeldPort {
    fn new() -> Self {
        use socket2::{Domain, Socket, Type};
        let holder = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        holder.set_reuse_port(true).unwrap();
        holder
            .bind(&SocketAddr::from(([127, 0, 0, 1], 0)).into())
            .unwrap();
        let addr = holder.local_addr().unwrap().as_socket().unwrap();
        HeldPort {
            addr,
            _holder: holder,
        }
    }

    /// Starts backend `id` on the held port.
    async fn serve(&self, id: i64) -> TestServer {
        use grpc_compio::server::ListenerOptions;
        let listener =
            common::rebind_with(self.addr, || ListenerOptions::new().reuse_port(true)).await;
        serve_on(id, listener)
    }
}

/// An address that refuses connections while the value lives (see
/// [`Refusing`]).
fn dead_addr(id: i64) -> Refusing {
    Refusing::new(&format!("10.0.1.{id}"))
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}")).unwrap()
}

/// The endpoint resolver addresses are dialed with.
fn template() -> Endpoint {
    Endpoint::from_static("http://backends:50051")
}

async fn who(c: &Client<Channel>) -> Result<i64, Status> {
    let resp = c
        .unary(
            Request::new(Num { value: 0 }),
            "/test.Who/Who",
            Codec::default(),
        )
        .await?;
    Ok(resp.into_inner().value)
}

async fn who_with(c: &Client<Channel>, req: Request<Num>) -> Result<i64, Status> {
    let resp = c.unary(req, "/test.Who/Who", Codec::default()).await?;
    Ok(resp.into_inner().value)
}

/// Calls until every backend in `ids`, and only those, has answered: all
/// are ready and in the rotation.
async fn until_all_answer(c: &Client<Channel>, ids: &[i64]) {
    let want: BTreeSet<i64> = ids.iter().copied().collect();
    let mut seen = BTreeSet::new();
    for _ in 0..1000 {
        match who(c).await {
            // Calls may still reach a backend just removed: start over.
            Ok(id) if !want.contains(&id) => seen.clear(),
            Ok(id) => {
                seen.insert(id);
            }
            Err(_) => {}
        }
        if seen == want {
            return;
        }
        rt::sleep(Duration::from_millis(5)).await;
    }
    panic!("only {seen:?} of {want:?} answered");
}

/// Makes `n` calls; how many each backend answered.
async fn spread(c: &Client<Channel>, n: usize) -> BTreeMap<i64, usize> {
    let mut counts = BTreeMap::new();
    for _ in 0..n {
        *counts.entry(who(c).await.unwrap()).or_default() += 1;
    }
    counts
}

const POLICIES: [Policy; 2] = [Policy::PickFirst, Policy::RoundRobin];
