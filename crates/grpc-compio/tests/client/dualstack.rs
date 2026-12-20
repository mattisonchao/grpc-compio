//! Dual-stack backends (gRFC A61): an endpoint's addresses and pick_first's
//! endpoints race with Happy Eyeballs, 250 ms apart, with address families
//! interleaved. A "silent" address accepts TCP connections but never speaks
//! HTTP/2, so a dial to it never becomes ready: without Happy Eyeballs it
//! would hold the channel until the 20 s connect timeout.

use crate::common;

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use common::Trigger;
use grpc_compio::client::resolver::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, Listener, ListenerOptions, NamedService, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};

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

/// The attempt delay, and how long a dial may take at most here: far below
/// the 20 s connect timeout a silent address would otherwise cost.
const DELAY: Duration = Duration::from_millis(250);
const SOON: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Family {
    V4,
    V6,
}

/// Address `n` of `family`: its own simulated host, or any free loopback
/// port on compio.
fn addr(n: u8, family: Family) -> SocketAddr {
    let text = match (cfg!(grpc_compio_sim), family) {
        (true, Family::V4) => format!("10.0.6.{n}:50051"),
        (true, Family::V6) => format!("[fd00::6:{n}]:50051"),
        (false, Family::V4) => "127.0.0.1:0".to_owned(),
        (false, Family::V6) => "[::1]:0".to_owned(),
    };
    text.parse().unwrap()
}

/// A listener that never accepts: dials to it connect but never get the
/// server's HTTP/2 preface. `None` when the family isn't available here.
async fn silent(n: u8, family: Family) -> Option<rt::TcpListener> {
    rt::TcpListener::bind(addr(n, family)).await.ok()
}

/// How many connections `listener` has received.
async fn dialed(listener: &rt::TcpListener) -> usize {
    let mut n = 0;
    while rt::timeout(Duration::from_millis(50), listener.accept())
        .await
        .is_ok()
    {
        n += 1;
    }
    n
}

struct TestServer {
    addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

#[cfg(grpc_compio_sim)]
fn spawn_on(
    addr: SocketAddr,
    f: impl Future<Output = Result<(), Error>> + 'static,
) -> rt::JoinHandle<Result<(), Error>> {
    rt::sim::spawn_on_host(addr.ip(), f)
}

#[cfg(not(grpc_compio_sim))]
fn spawn_on(
    _addr: SocketAddr,
    f: impl Future<Output = Result<(), Error>> + 'static,
) -> rt::JoinHandle<Result<(), Error>> {
    rt::spawn(f)
}

/// Backend `n` of `family`; `None` when the family isn't available here.
async fn backend(n: u8, family: Family) -> Option<TestServer> {
    let listener = Listener::bind(addr(n, family), ListenerOptions::new())
        .await
        .ok()?;
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = Server::builder();
    let serving = spawn_on(
        addr,
        server
            .add_service(Who(n.into()))
            .serve_with_listener(listener, stop.clone().wait()),
    );
    Some(TestServer {
        addr,
        stop,
        serving,
    })
}

impl TestServer {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }
}

/// A resolver the test feeds endpoint lists.
#[derive(Clone, Default)]
struct Feed(Rc<RefCell<(VecDeque<ResolverUpdate>, Option<Waker>)>>);

impl Feed {
    fn push(&self, endpoints: Vec<ResolvedEndpoint>) {
        let mut s = self.0.borrow_mut();
        s.0.push_back(ResolverUpdate::new(endpoints));
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }
}

impl NameResolver for Feed {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            match s.0.pop_front() {
                Some(update) => Poll::Ready(Ok(update)),
                None => {
                    s.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

fn template() -> Endpoint {
    Endpoint::from_static("http://backends:50051")
}

fn channel(endpoints: Vec<ResolvedEndpoint>) -> Channel {
    let feed = Feed::default();
    feed.push(endpoints);
    Channel::balanced(template(), feed).build()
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

/// Runs one call, returning who answered and how long it took.
async fn timed_call(channel: &Channel) -> (i64, Duration) {
    let c = Client::new(channel.clone());
    let start = rt::now();
    let id = who(&c).await.unwrap();
    (id, rt::now() - start)
}

#[test]
fn a_silent_address_does_not_hold_up_its_endpoint() {
    rt::test(|| async {
        let quiet = silent(1, Family::V4).await.unwrap();
        let server = backend(2, Family::V4).await.unwrap();
        let channel = channel(vec![ResolvedEndpoint::new([
            quiet.local_addr().unwrap(),
            server.addr,
        ])]);
        // The second address starts once the first has run alone for the
        // attempt delay, and wins.
        let (id, took) = timed_call(&channel).await;
        assert_eq!(id, 2);
        assert!(took >= DELAY && took < SOON, "{took:?}");
        assert_eq!(dialed(&quiet).await, 1);
        channel.close();
        server.shutdown().await;
    });
}

#[test]
fn pick_first_races_its_endpoints() {
    rt::test(|| async {
        let quiet = silent(3, Family::V4).await.unwrap();
        let server = backend(4, Family::V4).await.unwrap();
        // pick_first (the default) over two endpoints of one address each,
        // as a DNS resolver returns them.
        let channel = channel(vec![
            ResolvedEndpoint::new([quiet.local_addr().unwrap()]),
            ResolvedEndpoint::new([server.addr]),
        ]);
        let (id, took) = timed_call(&channel).await;
        assert_eq!(id, 4);
        assert!(took >= DELAY && took < SOON, "{took:?}");
        // The first endpoint's attempt kept running meanwhile.
        assert_eq!(dialed(&quiet).await, 1);
        channel.close();
        server.shutdown().await;
    });
}

#[test]
fn address_families_take_turns() {
    rt::test(|| async {
        let (Some(server), Some(first), Some(second)) = (
            backend(5, Family::V6).await,
            silent(6, Family::V4).await,
            silent(7, Family::V4).await,
        ) else {
            eprintln!("no IPv6 loopback here: skipped");
            return;
        };
        // Listed IPv4, IPv4, IPv6: tried IPv4, IPv6, IPv4, so the IPv6
        // server answers after one delay, before the second IPv4 address
        // gets its turn.
        let channel = channel(vec![ResolvedEndpoint::new([
            first.local_addr().unwrap(),
            second.local_addr().unwrap(),
            server.addr,
        ])]);
        let (id, took) = timed_call(&channel).await;
        assert_eq!(id, 5);
        assert!(took >= DELAY && took < SOON, "{took:?}");
        assert_eq!(dialed(&first).await, 1);
        assert_eq!(dialed(&second).await, 0);
        channel.close();
        server.shutdown().await;
    });
}

#[test]
fn every_address_failing_reports_the_last_failure() {
    rt::test(|| async {
        let refusing = [
            common::Refusing::new("10.0.6.8"),
            common::Refusing::new("10.0.6.9"),
        ];
        let channel = channel(vec![ResolvedEndpoint::new(refusing.iter().map(|r| r.addr))]);
        let c = Client::new(channel.clone());
        let err = who(&c).await.unwrap_err();
        assert_eq!(err.code(), grpc_compio::Code::Unavailable);
        assert!(
            err.message().contains(&refusing[1].addr.to_string()),
            "{err:?}"
        );
        channel.close();
    });
}

/// A host name with an IPv4 and an IPv6 address, as DNS returns them, on a
/// channel made from the endpoint alone.
#[cfg(grpc_compio_sim)]
#[test]
fn a_dual_stack_host_name_connects_on_the_working_family() {
    use grpc_compio::rt::sim::net::register_host;
    rt::test(|| async {
        let quiet = silent(10, Family::V4).await.unwrap();
        let server = backend(10, Family::V6).await.unwrap();
        register_host(
            "dual.example",
            vec![quiet.local_addr().unwrap().ip(), server.addr.ip()],
        );
        let channel = Endpoint::from_static("http://dual.example:50051").connect_lazy();
        let (id, took) = timed_call(&channel).await;
        assert_eq!(id, 10);
        assert!(took >= DELAY && took < SOON, "{took:?}");
        channel.close();
        server.shutdown().await;
    });
}

#[test]
fn reordered_addresses_keep_the_connection() {
    rt::test(|| async {
        let quiet = silent(11, Family::V4).await.unwrap();
        let server = backend(12, Family::V4).await.unwrap();
        let quiet_addr = quiet.local_addr().unwrap();
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone()).build();
        feed.push(vec![ResolvedEndpoint::new([server.addr, quiet_addr])]);
        let (id, took) = timed_call(&channel).await;
        assert_eq!(id, 12);
        assert!(took < DELAY, "{took:?}");
        // The same endpoint with its addresses in another order (gRFC A61):
        // its connection stays. A new connection would try the silent
        // address alone for the attempt delay first.
        feed.push(vec![ResolvedEndpoint::new([quiet_addr, server.addr])]);
        rt::sleep(Duration::from_millis(10)).await;
        for _ in 0..3 {
            let (id, took) = timed_call(&channel).await;
            assert_eq!(id, 12);
            assert!(took < DELAY, "{took:?}");
        }
        assert_eq!(dialed(&quiet).await, 0);
        channel.close();
        server.shutdown().await;
    });
}
