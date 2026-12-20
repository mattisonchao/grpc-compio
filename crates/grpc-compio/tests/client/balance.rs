//! Balanced channels against several servers: round_robin, pick_first,
//! resolver updates, failures, deadlines and wait-for-ready. Runs on compio
//! (servers on 127.0.0.1 ports) and under the simulators (servers on their
//! own simulated machines).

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
    /// Its serving; dropping it stops the backend under the built-in
    /// simulator.
    serving: Pin<Box<dyn Future<Output = Result<(), Error>>>>,
    /// The process it runs in on compio-sim, when it has a machine of its
    /// own.
    #[cfg(compio_sim)]
    process: Option<compio_sim::process::Process>,
}

impl TestServer {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap();
    }
}

/// Where backend `id` listens: its own host under the simulator, any free
/// port on compio.
#[cfg(not(compio_sim))]
fn listen_addr(id: i64) -> SocketAddr {
    let _ = id;
    "127.0.0.1:0".parse().unwrap()
}

#[cfg(compio_sim)]
thread_local! {
    /// The backends' machines in this run. compio-sim runs each run of a
    /// seed on a thread of its own.
    static MACHINES: std::cell::RefCell<Vec<compio_sim::machine::Machine>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// On compio-sim, a new machine for backend `id`, where it listens on
/// port 50051.
#[cfg(compio_sim)]
fn listen_addr(id: i64) -> SocketAddr {
    let machine = compio_sim::process::spawn(format!("backend-{id}"), || async {}).machine();
    MACHINES.with_borrow_mut(|machines| machines.push(machine));
    SocketAddr::new(machine.ip(), 50051)
}

/// Starts backend `id` on `addr`.
async fn serve(id: i64, addr: SocketAddr) -> TestServer {
    // On compio-sim, a backend whose address is a backend machine's runs
    // in a process there; one on loopback runs with the test.
    #[cfg(compio_sim)]
    if let Some(machine) =
        MACHINES.with_borrow(|machines| machines.iter().copied().find(|m| m.ip() == addr.ip()))
    {
        let stop = Trigger::default();
        let listening = Trigger::default();
        let host = common::on_machine(machine, &format!("backend-{id}"), {
            let (stop, listening) = (stop.clone(), listening.clone());
            async move {
                let any = SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), addr.port());
                let listener = common::rebind(any).await;
                listening.fire();
                let mut server = Server::builder();
                server
                    .add_service(Who(id))
                    .serve_with_listener(listener, stop.wait())
                    .await
            }
        });
        listening.wait().await;
        let process = host.process;
        return TestServer {
            addr,
            stop,
            serving: Box::pin(host.join()),
            process: Some(process),
        };
    }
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
        #[cfg(compio_sim)]
        process: None,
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
#[cfg(not(compio_sim))]
struct HeldPort {
    addr: SocketAddr,
    _holder: socket2::Socket,
}

#[cfg(not(compio_sim))]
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

#[test]
fn round_robin_spreads_calls() {
    rt::test(|| async {
        let backends = [backend(1).await, backend(2).await, backend(3).await];
        let channel = Channel::balance_list(backends.iter().map(|b| endpoint(b.addr)));
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2, 3]).await;
        let counts = spread(&c, 30).await;
        assert_eq!(counts, BTreeMap::from([(1, 10), (2, 10), (3, 10)]));
        channel.close();
        for b in backends {
            b.shutdown().await;
        }
    });
}

#[test]
fn concurrent_calls_spread_too() {
    rt::test(|| async {
        let backends = [backend(1).await, backend(2).await];
        let channel = Channel::balance_list(backends.iter().map(|b| endpoint(b.addr)));
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2]).await;
        let calls: Vec<_> = (0..40)
            .map(|_| {
                let c = c.clone();
                rt::spawn(async move { who(&c).await.unwrap() })
            })
            .collect();
        let mut counts = BTreeMap::<i64, usize>::new();
        for call in calls {
            *counts.entry(call.await.unwrap()).or_default() += 1;
        }
        assert_eq!(counts, BTreeMap::from([(1, 20), (2, 20)]));
        channel.close();
        for b in backends {
            b.shutdown().await;
        }
    });
}

#[test]
fn a_server_going_down_leaves_the_rotation() {
    rt::test(|| async {
        let [b1, b2, b3] = [backend(1).await, backend(2).await, backend(3).await];
        let channel = Channel::balance_list([b1.addr, b2.addr, b3.addr].map(endpoint));
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2, 3]).await;
        b2.shutdown().await;
        // Give the client a moment to see the connection end.
        rt::sleep(Duration::from_millis(200)).await;
        let counts = spread(&c, 20).await;
        assert_eq!(counts, BTreeMap::from([(1, 10), (3, 10)]));
        assert!(channel.is_connected());
        channel.close();
        b1.shutdown().await;
        b3.shutdown().await;
    });
}

#[test]
fn a_server_coming_back_rejoins_the_rotation() {
    rt::test(|| async {
        let [b1, b2] = [backend(1).await, backend(2).await];
        let addr2 = b2.addr;
        let channel = Channel::balance_list([b1.addr, addr2].map(endpoint));
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2]).await;
        b2.shutdown().await;
        rt::sleep(Duration::from_millis(200)).await;
        assert_eq!(spread(&c, 4).await, BTreeMap::from([(1, 4)]));
        // Back on the same address: reconnected after its backoff.
        let b2 = serve(2, addr2).await;
        rt::sleep(Duration::from_secs(4)).await;
        assert_eq!(spread(&c, 4).await, BTreeMap::from([(1, 2), (2, 2)]));
        channel.close();
        b1.shutdown().await;
        b2.shutdown().await;
    });
}

#[test]
fn pick_first_uses_one_server_and_fails_over() {
    rt::test(|| async {
        let dead = dead_addr(9);
        let [b1, b2] = [backend(1).await, backend(2).await];
        let resolver = StaticResolver::new([dead.addr, b1.addr, b2.addr]);
        let channel = Channel::balance_with(template(), resolver, Policy::PickFirst);
        let c = Client::new(channel.clone());
        // The first address is down: every call goes to the second.
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(1, 10)]));
        b1.shutdown().await;
        rt::sleep(Duration::from_millis(200)).await;
        // Then to the third.
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(2, 10)]));
        channel.close();
        b2.shutdown().await;
    });
}

#[test]
fn pick_first_is_the_default_policy() {
    assert!(matches!(Policy::default(), Policy::PickFirst));
}

#[test]
fn resolver_updates_add_and_remove_backends() {
    rt::test(|| async {
        let [b1, b2, b3] = [backend(1).await, backend(2).await, backend(3).await];
        let resolver = ManualResolver::new();
        resolver.update(vec![b1.addr, b2.addr]);
        let channel = Channel::balance_with(template(), resolver.clone(), Policy::RoundRobin);
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2]).await;
        // Adds the third, removes the first.
        resolver.update(vec![b2.addr, b3.addr]);
        until_all_answer(&c, &[2, 3]).await;
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(2, 5), (3, 5)]));
        // Removing every address fails calls.
        resolver.update(vec![]);
        rt::sleep(Duration::from_millis(10)).await;
        assert_eq!(who(&c).await.unwrap_err().code(), Code::Unavailable);
        resolver.update(vec![b1.addr]);
        until_all_answer(&c, &[1]).await;
        channel.close();
        for b in [b1, b2, b3] {
            b.shutdown().await;
        }
    });
}

#[test]
fn a_failed_connection_asks_the_resolver_again() {
    rt::test(|| async {
        let b1 = backend(1).await;
        let resolver = ManualResolver::new();
        resolver.update(vec![b1.addr]);
        let channel = Channel::balance_with(template(), resolver.clone(), Policy::RoundRobin);
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await.unwrap(), 1);
        assert_eq!(resolver.resolve_now_count(), 0);
        b1.shutdown().await;
        rt::sleep(Duration::from_millis(200)).await;
        assert!(resolver.resolve_now_count() > 0);
        channel.close();
    });
}

#[test]
fn all_addresses_down_is_unavailable() {
    rt::test(|| async {
        for policy in [Policy::RoundRobin, Policy::PickFirst] {
            let dead = [dead_addr(1), dead_addr(2)];
            let addrs = [dead[0].addr, dead[1].addr];
            let channel =
                Channel::balance_with(template(), StaticResolver::new(addrs), policy.clone());
            let c = Client::new(channel.clone());
            let err = who(&c).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{policy:?}: {err:?}");
            // Still failing fast while backing off.
            let err = who(&c).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{policy:?}: {err:?}");
            assert!(channel.ready().await.is_err());
            assert!(!channel.is_connected());
        }
    });
}

#[test]
fn all_addresses_down_with_wait_for_ready_is_deadline_exceeded() {
    rt::test(|| async {
        for policy in [Policy::RoundRobin, Policy::PickFirst] {
            let dead = [dead_addr(1), dead_addr(2)];
            let addrs = [dead[0].addr, dead[1].addr];
            let channel =
                Channel::balance_with(template(), StaticResolver::new(addrs), policy.clone());
            let c = Client::new(channel.clone());
            let mut req = Request::new(Num { value: 0 });
            req.set_wait_for_ready(true);
            req.set_timeout(Duration::from_millis(300));
            let start = rt::now();
            let err = who_with(&c, req).await.unwrap_err();
            assert_eq!(err.code(), Code::DeadlineExceeded, "{policy:?}: {err:?}");
            assert!(rt::now() - start < Duration::from_secs(5));
        }
    });
}

#[test]
fn wait_for_ready_reaches_a_server_that_starts_later() {
    rt::test(|| async {
        let dead = dead_addr(1);
        let addr = dead.addr;
        let channel = Channel::balance_list([endpoint(addr)]);
        let c = Client::new(channel.clone());
        let starter = rt::spawn(async move {
            rt::sleep(Duration::from_millis(200)).await;
            // Free the port only now, right before the server binds it.
            dead.release();
            serve(1, addr).await
        });
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        req.set_timeout(Duration::from_secs(30));
        assert_eq!(who_with(&c, req).await.unwrap(), 1);
        channel.close();
        starter.await.unwrap().shutdown().await;
    });
}

#[test]
fn calls_wait_for_the_first_resolution() {
    rt::test(|| async {
        let b1 = backend(1).await;
        let resolver = ManualResolver::new();
        let channel = Channel::balance_with(template(), resolver.clone(), Policy::PickFirst);
        let c = Client::new(channel.clone());
        let call = rt::spawn(async move { who(&c).await });
        rt::sleep(Duration::from_millis(100)).await;
        resolver.update(vec![b1.addr]);
        assert_eq!(call.await.unwrap().unwrap(), 1);
        channel.close();
        b1.shutdown().await;
    });
}

#[test]
fn the_template_deadline_applies() {
    rt::test(|| async {
        let resolver = ManualResolver::new();
        let template = template().timeout(Duration::from_millis(100));
        let channel = Channel::balance_with(template, resolver, Policy::RoundRobin);
        let c = Client::new(channel);
        // No address ever comes: the default deadline ends the wait.
        let err = who(&c).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
    });
}

#[test]
fn an_empty_list_is_unavailable() {
    rt::test(|| async {
        let c = Client::new(Channel::balance_list([]));
        assert_eq!(who(&c).await.unwrap_err().code(), Code::Unavailable);
    });
}

const POLICIES: [Policy; 2] = [Policy::PickFirst, Policy::RoundRobin];

#[test]
fn manual_resolver_errors_before_a_list_fail_calls_until_one_comes() {
    rt::test(|| async {
        let b1 = backend(1).await;
        for policy in POLICIES {
            let resolver = ManualResolver::new();
            resolver.fail("no such host");
            let channel = Channel::balance_with(template(), resolver.clone(), policy.clone());
            let c = Client::new(channel.clone());
            let err = who(&c).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{policy:?}: {err:?}");
            assert!(
                err.message().contains("no such host"),
                "{policy:?}: {err:?}"
            );
            // A later error replaces the reported one.
            resolver.fail("still no such host");
            rt::sleep(Duration::from_millis(10)).await;
            let err = who(&c).await.unwrap_err();
            assert!(
                err.message().contains("still no such host"),
                "{policy:?}: {err:?}"
            );
            // Recovery: the first list is used.
            resolver.update([b1.addr]);
            until_all_answer(&c, &[1]).await;
            channel.close();
        }
        b1.shutdown().await;
    });
}

#[test]
fn manual_resolver_errors_keep_the_current_list() {
    rt::test(|| async {
        let b1 = backend(1).await;
        for policy in POLICIES {
            let resolver = ManualResolver::new();
            resolver.update([b1.addr]);
            let channel = Channel::balance_with(template(), resolver.clone(), policy.clone());
            let c = Client::new(channel.clone());
            assert_eq!(who(&c).await.unwrap(), 1, "{policy:?}");
            resolver.fail("the registry is down");
            rt::sleep(Duration::from_millis(10)).await;
            for _ in 0..5 {
                assert_eq!(who(&c).await.unwrap(), 1, "{policy:?}");
            }
            channel.close();
        }
        b1.shutdown().await;
    });
}

#[test]
fn manual_resolver_updates_move_pick_first() {
    rt::test(|| async {
        let [b1, b2] = [backend(1).await, backend(2).await];
        let resolver = ManualResolver::new();
        resolver.update([b1.addr, b2.addr]);
        let channel = Channel::balance_with(template(), resolver.clone(), Policy::PickFirst);
        let c = Client::new(channel.clone());
        assert_eq!(spread(&c, 5).await, BTreeMap::from([(1, 5)]));
        // A list that keeps the connection in use keeps using it.
        resolver.update([b2.addr, b1.addr]);
        rt::sleep(Duration::from_millis(10)).await;
        assert_eq!(spread(&c, 5).await, BTreeMap::from([(1, 5)]));
        // A list without it starts over on the new list.
        resolver.update([b2.addr]);
        until_all_answer(&c, &[2]).await;
        // No addresses: calls fail, until a list comes again.
        resolver.update([]);
        rt::sleep(Duration::from_millis(10)).await;
        assert_eq!(who(&c).await.unwrap_err().code(), Code::Unavailable);
        resolver.update([b1.addr]);
        until_all_answer(&c, &[1]).await;
        channel.close();
        for b in [b1, b2] {
            b.shutdown().await;
        }
    });
}

#[test]
fn manual_resolver_is_asked_again_after_a_lost_connection() {
    rt::test(|| async {
        for policy in POLICIES {
            let b1 = backend(1).await;
            let resolver = ManualResolver::new();
            resolver.update([b1.addr]);
            let channel = Channel::balance_with(template(), resolver.clone(), policy.clone());
            let c = Client::new(channel.clone());
            assert_eq!(who(&c).await.unwrap(), 1, "{policy:?}");
            assert_eq!(resolver.resolve_now_count(), 0, "{policy:?}");
            let addr = b1.addr;
            b1.shutdown().await;
            rt::sleep(Duration::from_millis(200)).await;
            assert!(resolver.resolve_now_count() > 0, "{policy:?}");
            // The server comes back at the same address: calls recover.
            let b1 = serve(1, addr).await;
            until_all_answer(&c, &[1]).await;
            channel.close();
            b1.shutdown().await;
        }
    });
}

/// Sends calls with `x-backend: <n>` to the n-th ready backend.
struct ByHeader;

impl Picker for ByHeader {
    fn pick(&self, call: &PickInfo<'_>, _ready: &[Backend]) -> usize {
        assert_eq!(call.path(), "/test.Who/Who");
        call.metadata()
            .get("x-backend")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    }
}

fn by_header(n: usize) -> Request<Num> {
    let mut req = Request::new(Num { value: 0 });
    req.metadata_mut()
        .insert("x-backend", MetadataValue::try_from(n.to_string()).unwrap());
    req
}

#[test]
fn a_custom_picker_chooses_the_backend() {
    rt::test(|| async {
        let [b1, b2] = [backend(1).await, backend(2).await];
        let resolver = StaticResolver::new([b1.addr, b2.addr]);
        let channel = Channel::balance_with(template(), resolver, Policy::custom(ByHeader));
        let c = Client::new(channel.clone());
        // Until both backends are ready.
        for _ in 0..1000 {
            let first = who_with(&c, by_header(0)).await.ok();
            let second = who_with(&c, by_header(1)).await.ok();
            if (first, second) == (Some(1), Some(2)) {
                break;
            }
            rt::sleep(Duration::from_millis(5)).await;
        }
        for (n, want) in [(0, 1), (1, 2), (2, 1), (1, 2)] {
            assert_eq!(who_with(&c, by_header(n)).await.unwrap(), want);
        }
        channel.close();
        b1.shutdown().await;
        b2.shutdown().await;
    });
}

#[cfg(compio_sim)]
mod sim {
    use std::net::IpAddr;

    use grpc_compio::client::resolver::DnsResolver;

    use super::*;

    /// Points `name` at `ips`, replacing what it named before.
    #[cfg(compio_sim)]
    fn register_host(name: &str, ips: Vec<IpAddr>) {
        compio_sim::net::remove_host(name);
        for ip in ips {
            compio_sim::net::add_host(name, ip);
        }
    }

    fn ips(backends: &[&TestServer]) -> Vec<IpAddr> {
        backends.iter().map(|b| b.addr.ip()).collect()
    }

    #[test]
    fn dns_updates_add_and_remove_backends() {
        rt::test(|| async {
            let [b1, b2, b3] = [backend(1).await, backend(2).await, backend(3).await];
            register_host("backends", ips(&[&b1, &b2]));
            // Polling is opt-in.
            let resolver =
                DnsResolver::new("backends", 50051).refresh_interval(Duration::from_secs(30));
            let channel = Channel::balance_with(template(), resolver, Policy::RoundRobin);
            let c = Client::new(channel.clone());
            until_all_answer(&c, &[1, 2]).await;
            register_host("backends", ips(&[&b2, &b3]));
            // Picked up on the next refresh, 30 s on.
            rt::sleep(Duration::from_secs(31)).await;
            assert_eq!(spread(&c, 10).await, BTreeMap::from([(2, 5), (3, 5)]));
            channel.close();
            for b in [b1, b2, b3] {
                b.shutdown().await;
            }
        });
    }

    #[test]
    fn dns_is_not_polled_by_default() {
        rt::test(|| async {
            let [b1, b2] = [backend(1).await, backend(2).await];
            register_host("backends", ips(&[&b1]));
            let resolver = DnsResolver::new("backends", 50051);
            let channel = Channel::balance_with(template(), resolver, Policy::RoundRobin);
            let c = Client::new(channel.clone());
            assert_eq!(who(&c).await.unwrap(), 1);
            // The name changes, but nothing fails: no lookup, as gRPC C++
            // and grpc-go don't poll either.
            register_host("backends", ips(&[&b2]));
            rt::sleep(Duration::from_secs(5 * 60)).await;
            assert_eq!(spread(&c, 4).await, BTreeMap::from([(1, 4)]));
            channel.close();
            for b in [b1, b2] {
                b.shutdown().await;
            }
        });
    }

    #[test]
    fn dns_looks_again_after_a_connection_fails() {
        rt::test(|| async {
            let [b1, b2] = [backend(1).await, backend(2).await];
            register_host("backends", ips(&[&b1]));
            let resolver = DnsResolver::new("backends", 50051);
            let channel = Channel::balance_with(template(), resolver, Policy::PickFirst);
            let c = Client::new(channel.clone());
            assert_eq!(who(&c).await.unwrap(), 1);
            // The server moves: its old address goes down.
            register_host("backends", ips(&[&b2]));
            b1.shutdown().await;
            // The lookup the failure asks for comes 30 s after the first
            // one, as gRPC C++ and grpc-go space them.
            rt::sleep(Duration::from_secs(31)).await;
            assert_eq!(who(&c).await.unwrap(), 2);
            channel.close();
            b2.shutdown().await;
        });
    }

    #[test]
    fn a_partitioned_server_leaves_the_rotation() {
        rt::test(|| async {
            let [b1, b2] = [backend(1).await, backend(2).await];
            let channel = Channel::balance_list([b1.addr, b2.addr].map(endpoint));
            let c = Client::new(channel.clone());
            until_all_answer(&c, &[1, 2]).await;
            // The server crashes: its connections reset, and nothing
            // listens any more.
            #[cfg(compio_sim)]
            {
                let process = b2.process.expect("a backend with a machine of its own");
                compio_sim::net::reset(process.machine(), compio_sim::net::Group::all());
                compio_sim::process::kill(process);
            }
            rt::sleep(Duration::from_millis(200)).await;
            assert_eq!(spread(&c, 6).await, BTreeMap::from([(1, 6)]));
            channel.close();
            b1.shutdown().await;
        });
    }
}

/// Follows `channel`'s state changes until it is `want`, failing after 10 s.
/// Returns the states seen on the way, `want` last.
async fn until_state(channel: &Channel, want: ConnectivityState) -> Vec<ConnectivityState> {
    let mut seen = vec![channel.state(false)];
    let deadline = rt::now() + Duration::from_secs(10);
    while *seen.last().unwrap() != want {
        let from = *seen.last().unwrap();
        let mut change = pin!(channel.wait_for_state_change(from));
        let mut timer = pin!(rt::sleep_until(deadline));
        let next = poll_fn(|cx| {
            if let Poll::Ready(state) = change.as_mut().poll(cx) {
                return Poll::Ready(Some(state));
            }
            timer.as_mut().poll(cx).map(|()| None)
        })
        .await;
        match next {
            Some(state) => seen.push(state),
            None => panic!("never {want}: saw {seen:?}"),
        }
    }
    seen
}

#[test]
fn connectivity_of_a_channel_to_one_endpoint() {
    use ConnectivityState::*;
    rt::test(|| async {
        // On compio the port stays the test's between the backend's two
        // runs; on compio-sim the backend has a machine of its own.
        #[cfg(not(compio_sim))]
        let port = HeldPort::new();
        #[cfg(not(compio_sim))]
        let b1 = port.serve(1).await;
        #[cfg(compio_sim)]
        let b1 = backend(1).await;
        let addr = b1.addr;
        let channel = Channel::from_endpoint(endpoint(addr));
        assert_eq!(channel.state(false), Idle);
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(channel.state(false), Idle, "asking without connecting");
        assert!(!channel.is_connected());
        // Asking to connect: idle, connecting, ready.
        assert_eq!(channel.state(true), Idle);
        let seen = until_state(&channel, Ready).await;
        assert!(
            seen == [Idle, Connecting, Ready] || seen == [Idle, Ready],
            "{seen:?}"
        );
        assert!(channel.is_connected());
        // A state that already differs is returned at once.
        assert_eq!(channel.wait_for_state_change(Idle).await, Ready);
        // Losing the connection: back to idle, and nothing reconnects.
        b1.shutdown().await;
        assert_eq!(until_state(&channel, Idle).await.last(), Some(&Idle));
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(channel.state(false), Idle);
        // Nothing listens now: connecting fails.
        channel.state(true);
        let seen = until_state(&channel, TransientFailure).await;
        assert!(!seen.contains(&Ready), "{seen:?}");
        // The server comes back: the channel retries on its own after its
        // backoff, and stays failing until then.
        #[cfg(not(compio_sim))]
        let b1 = port.serve(1).await;
        #[cfg(compio_sim)]
        let b1 = serve(1, addr).await;
        let seen = until_state(&channel, Ready).await;
        assert!(!seen.contains(&Idle), "{seen:?}");
        // Close brings it back to idle at once.
        channel.close();
        assert_eq!(channel.state(false), Idle);
        b1.shutdown().await;
    });
}

#[test]
fn connectivity_of_a_round_robin_channel_adds_up_its_connections() {
    use ConnectivityState::*;
    rt::test(|| async {
        let b1 = backend(1).await;
        let dead = dead_addr(2);
        let channel = Channel::balance_list([endpoint(b1.addr), endpoint(dead.addr)]);
        channel.state(true);
        // One ready connection is enough.
        until_state(&channel, Ready).await;
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(channel.state(false), Ready, "the dead one doesn't matter");
        // Every connection down: failing.
        b1.shutdown().await;
        let seen = until_state(&channel, TransientFailure).await;
        assert!(
            !seen.contains(&Idle),
            "round_robin reconnects at once: {seen:?}"
        );
        channel.close();
    });
}

#[test]
fn connectivity_follows_the_resolver() {
    use ConnectivityState::*;
    rt::test(|| async {
        let b1 = backend(1).await;
        for policy in POLICIES {
            let resolver = ManualResolver::new();
            let channel = Channel::balance_with(template(), resolver.clone(), policy.clone());
            assert_eq!(channel.state(false), Idle, "{policy:?}");
            channel.state(true);
            rt::sleep(Duration::from_millis(10)).await;
            assert_eq!(channel.state(false), Idle, "{policy:?}: no list yet");
            resolver.fail("no such host");
            until_state(&channel, TransientFailure).await;
            resolver.update([b1.addr]);
            until_state(&channel, Ready).await;
            // An error with a list in use changes nothing.
            resolver.fail("no such host");
            rt::sleep(Duration::from_millis(10)).await;
            assert_eq!(channel.state(false), Ready, "{policy:?}");
            // No addresses at all: failing.
            resolver.update([]);
            until_state(&channel, TransientFailure).await;
            channel.close();
        }
        b1.shutdown().await;
    });
}

#[test]
fn a_waiting_task_sees_the_change() {
    use ConnectivityState::*;
    rt::test(|| async {
        let b1 = backend(1).await;
        let channel = Channel::from_endpoint(endpoint(b1.addr));
        let watcher = {
            let channel = channel.clone();
            rt::spawn(async move { channel.wait_for_state_change(Idle).await })
        };
        rt::sleep(Duration::from_millis(50)).await;
        // A call wakes the channel; the watcher sees it leave idle.
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await.unwrap(), 1);
        let state = watcher.await.unwrap();
        assert!(matches!(state, Connecting | Ready), "{state:?}");
        channel.close();
        b1.shutdown().await;
    });
}

#[test]
fn responses_name_the_backend_that_answered() {
    rt::test(|| async {
        let backends = [backend(1).await, backend(2).await];
        let resolver = StaticResolver::new(backends.iter().map(|b| b.addr));
        let channel = Channel::balance_with(template(), resolver, Policy::RoundRobin);
        let c = Client::new(channel.clone());
        until_all_answer(&c, &[1, 2]).await;
        for _ in 0..6 {
            let resp = c
                .unary(
                    Request::new(Num { value: 0 }),
                    "/test.Who/Who",
                    Codec::default(),
                )
                .await
                .unwrap();
            let id = resp.get_ref().value;
            assert_eq!(resp.remote_addr(), Some(backends[id as usize - 1].addr));
        }
        channel.close();
        for b in backends {
            b.shutdown().await;
        }
    });
}
