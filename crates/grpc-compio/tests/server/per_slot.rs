//! Serving on several slots, each a thread with its own runtime.

use std::collections::HashSet;
use std::future::Future;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Slot, SlotId};
use grpc_compio::rt;
use grpc_compio::server::PerSlot;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Router, Server};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

/// Answers with where the handler ran and the slot the service was built
/// for.
struct WhoAmI {
    slot: SlotId,
}

impl NamedService for WhoAmI {
    const NAME: &'static str = "test.WhoAmI";
}

/// Where this code runs: its thread's name, as `PerSlotServer` names its
/// threads.
fn running_on() -> String {
    std::thread::current().name().unwrap_or("?").to_owned()
}

impl Service for WhoAmI {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot.get();
        Grpc::new(ProstCodec::<Msg, Msg>::default())
            .unary(call, |_req| async move {
                Ok(Response::new(Msg {
                    text: format!("{}/{slot}", running_on()),
                }))
            })
            .await
    }
}

/// Asks `addr` over `connections` connections; returns each answer.
async fn ask(addr: std::net::SocketAddr, connections: usize) -> HashSet<String> {
    let mut seen = HashSet::new();
    // Many connections, so the kernel spreads them
    // across the slots' sockets.
    for _ in 0..connections {
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        let reply = client
            .unary(
                Request::new(Msg::default()),
                "/test.WhoAmI/Ask",
                ProstCodec::<Msg, Msg>::default(),
            )
            .await
            .unwrap()
            .into_inner()
            .text;
        // The handler runs on the slot its service was built for.
        let (thread, slot) = reply.split_once('/').unwrap();
        assert_eq!(thread, format!("grpc-compio-slot-{slot}"));
        seen.insert(reply);
        client.inner().close();
    }
    seen
}

/// Runs `body` where `PerSlot::start` can start `slots` slots: on the
/// test's thread.
async fn with_slots<T: 'static>(_slots: usize, body: impl Future<Output = T> + 'static) -> T {
    body.await
}

/// Slot `slot`'s `WhoAmI` server, listening on `addr`.
fn who_am_i_on(slot: Slot, addr: std::net::SocketAddr) -> Router {
    Server::builder()
        .listen(addr)
        .add_service(WhoAmI { slot: slot.id() })
}

/// Each slot's `WhoAmI` server, on a port the system picks.
fn who_am_i(slot: Slot) -> [Router; 1] {
    [who_am_i_on(slot, "127.0.0.1:0".parse().unwrap())]
}

/// Each slot's `WhoAmI` server, on `addr`.
fn who_am_i_at(addr: std::net::SocketAddr) -> impl Fn(Slot) -> [Router; 1] + Send + Sync + 'static {
    move |slot| [who_am_i_on(slot, addr)]
}

#[test]
fn started_slots_each_take_connections() {
    rt::test(|| {
        with_slots(4, async {
            let server = PerSlot::new(4).start(who_am_i).await.unwrap();
            let seen = ask(server.local_addr().expect("a shared address"), 64).await;
            if cfg!(target_os = "linux") {
                assert!(
                    seen.len() > 1,
                    "connections reached several slots: {seen:?}"
                );
            }
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn started_slots_hold_the_port() {
    rt::test(|| {
        with_slots(2, async {
            let server = PerSlot::new(2).start(who_am_i).await.unwrap();
            // A plain listener (without SO_REUSEPORT) on the same port fails.
            assert!(
                rt::TcpListener::bind(server.local_addr().expect("a shared address"))
                    .await
                    .is_err()
            );
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn start_on_a_port_in_use_fails() {
    rt::test(|| {
        with_slots(2, async {
            let taken = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = taken.local_addr().unwrap();
            let err = PerSlot::new(2).start(who_am_i_at(addr)).await.unwrap_err();
            assert!(matches!(err, Error::Bind { .. }), "{err:?}");
        })
    });
}

#[test]
fn calls_spread_across_slots_and_stay_on_their_slot() {
    let server = PerSlot::new(4).serve(who_am_i).unwrap();
    let seen = rt::block_on(ask(server.local_addr().expect("a shared address"), 64));
    if cfg!(target_os = "linux") {
        assert!(
            seen.len() > 1,
            "connections reached several slots: {seen:?}"
        );
    }
    server.shutdown();
    server.join().unwrap();
}

#[test]
fn port_in_use_fails_at_once() {
    let a = PerSlot::new(2).serve(who_am_i).unwrap();
    // A plain listener (without SO_REUSEPORT) on the same port fails.
    assert!(std::net::TcpListener::bind(a.local_addr().unwrap()).is_err());
    a.shutdown();
    a.join().unwrap();
}

#[test]
fn wait_sees_threaded_slots_stop() {
    let a = PerSlot::new(2).serve(who_am_i).unwrap();
    a.shutdown();
    rt::block_on(a.wait()).unwrap();
}

/// Answers after an hour, unless a shutdown's grace cancels the call;
/// counts the calls that reached it, on any slot.
#[derive(Clone, Default)]
struct Sleeper(std::sync::Arc<std::sync::atomic::AtomicU32>);

impl Sleeper {
    /// Waits until a call has reached the handler.
    async fn started(&self) {
        while self.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            rt::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
}

impl NamedService for Sleeper {
    const NAME: &'static str = "test.Sleeper";
}

impl Service for Sleeper {
    async fn call(&self, call: Call) -> Status {
        let started = self.0.clone();
        Grpc::new(ProstCodec::<Msg, Msg>::default())
            .unary(call, |_req| async move {
                started.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                rt::sleep(std::time::Duration::from_secs(3600)).await;
                Ok(Response::new(Msg::default()))
            })
            .await
    }
}

/// Each slot's server serving `sleeper`, on a port the system picks.
fn sleepers(sleeper: &Sleeper) -> impl Fn(Slot) -> [Router; 1] + Send + Sync + Clone + 'static {
    let sleeper = sleeper.clone();
    move |_slot| {
        [Server::builder()
            .listen("127.0.0.1:0".parse().unwrap())
            .add_service(sleeper.clone())]
    }
}

/// A call to the sleeper at `addr`, and how it ended.
async fn sleep_call(addr: std::net::SocketAddr) -> Status {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
        .unary(
            Request::new(Msg::default()),
            "/test.Sleeper/Sleep",
            ProstCodec::<Msg, Msg>::default(),
        )
        .await
        .unwrap_err()
}

const GRACE: std::time::Duration = std::time::Duration::from_millis(200);

/// Asserts a shutdown with `GRACE` took at least that long, and nowhere
/// near the hour its call would take (slack for a loaded machine).
fn about_the_grace(took: std::time::Duration) {
    assert!(took >= GRACE, "{took:?}");
    assert!(
        took < GRACE + std::time::Duration::from_secs(10),
        "{took:?}"
    );
}

/// `shutdown_with_grace` cancels the calls still running on started slots
/// once the grace passes, though the routers set no grace; only the first
/// shutdown counts.
#[test]
fn shutdown_with_grace_cancels_calls_on_started_slots() {
    rt::test(|| {
        with_slots(2, async {
            let sleeper = Sleeper::default();
            let server = PerSlot::new(2).start(sleepers(&sleeper)).await.unwrap();
            let call = rt::spawn(sleep_call(server.local_addr().unwrap()));
            sleeper.started().await;
            let start = rt::now();
            server.shutdown_with_grace(GRACE);
            // Too late to count.
            server.shutdown();
            server.shutdown_with_grace(std::time::Duration::from_secs(3600));
            server.wait().await.unwrap();
            about_the_grace(rt::now() - start);
            let status = call.await.unwrap();
            assert_eq!(status.code(), grpc_compio::Code::Cancelled, "{status:?}");
        })
    });
}

/// A plain `shutdown` keeps each router's `shutdown_grace`.
#[test]
fn shutdown_keeps_the_routers_grace() {
    rt::test(|| {
        with_slots(1, async {
            let sleeper = Sleeper::default();
            let serving = sleeper.clone();
            let server = PerSlot::new(1)
                .start(move |_| {
                    [Server::builder()
                        .listen("127.0.0.1:0".parse().unwrap())
                        .shutdown_grace(GRACE)
                        .add_service(serving.clone())]
                })
                .await
                .unwrap();
            let call = rt::spawn(sleep_call(server.local_addr().unwrap()));
            sleeper.started().await;
            let start = rt::now();
            server.shutdown();
            server.wait().await.unwrap();
            about_the_grace(rt::now() - start);
            assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
        })
    });
}

#[test]
fn shutdown_with_grace_cancels_calls_on_threaded_slots() {
    let sleeper = Sleeper::default();
    let server = PerSlot::new(2).serve(sleepers(&sleeper)).unwrap();
    let addr = server.local_addr().unwrap();
    rt::block_on(async move {
        let call = rt::spawn(sleep_call(addr));
        sleeper.started().await;
        let start = rt::now();
        server.shutdown_with_grace(GRACE);
        server.wait().await.unwrap();
        about_the_grace(rt::now() - start);
        assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
    });
}

/// The same on listeners the application makes (`PerSlot::serve_with`).
#[test]
fn shutdown_with_grace_cancels_calls_on_custom_listeners() {
    use grpc_compio::server::{Listener, ListenerOptions};
    let sleeper = Sleeper::default();
    let serving = sleeper.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let tx = std::sync::Mutex::new(tx);
    let server = PerSlot::new(1)
        .serve_with(move |_slot| {
            let router = Server::builder().add_service(serving.clone());
            let tx = tx.lock().unwrap().clone();
            async move {
                let listener =
                    Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new()).await?;
                tx.send(listener.local_addr()?).unwrap();
                Ok((router, listener))
            }
        })
        .unwrap();
    let addr = rx.recv().unwrap();
    rt::block_on(async move {
        let call = rt::spawn(sleep_call(addr));
        sleeper.started().await;
        let start = rt::now();
        server.shutdown_with_grace(GRACE);
        server.wait().await.unwrap();
        about_the_grace(rt::now() - start);
        assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
    });
}

/// Zero slots, or a placement that can't be met, fail with `Error::Config`
/// before anything binds.
#[test]
fn an_impossible_placement_fails_before_binding() {
    use grpc_compio::server::SlotPlacement;
    let addr: std::net::SocketAddr = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap()
    };
    let error = PerSlot::new(0).serve(who_am_i_at(addr)).unwrap_err();
    assert!(matches!(error, Error::Config(_)), "{error:?}");
    let too_many = PerSlot::new(100_000)
        .slot_placement(SlotPlacement::Spread)
        .serve(who_am_i_at(addr))
        .unwrap_err();
    assert!(matches!(too_many, Error::Config(_)), "{too_many:?}");
    let explicit = PerSlot::new(1)
        .slot_placement(SlotPlacement::Explicit(vec![usize::MAX]))
        .serve_with(|_slot| async { unreachable!("nothing starts") })
        .unwrap_err();
    assert!(matches!(explicit, Error::Config(_)), "{explicit:?}");
    // Nothing bound the port.
    drop(std::net::TcpListener::bind(addr).expect("the port is still free"));
}

/// Unpinned slots report no CPU.
#[test]
fn unpinned_slots_have_no_cpu() {
    let server = PerSlot::new(2)
        .serve(|slot| {
            assert_eq!(slot.cpu(), None);
            who_am_i(slot)
        })
        .unwrap();
    assert_eq!(server.cpus(), &[None, None]);
    server.shutdown();
    server.join().unwrap();
}

/// The CPUs this process may run on, from `/proc`.
#[cfg(target_os = "linux")]
pub(super) fn allowed_cpus() -> Vec<usize> {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let list = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .unwrap();
    list.trim()
        .split(',')
        .flat_map(|part| match part.split_once('-') {
            Some((a, b)) => a.parse::<usize>().unwrap()..=b.parse().unwrap(),
            None => {
                let cpu = part.parse::<usize>().unwrap();
                cpu..=cpu
            }
        })
        .collect()
}

/// The CPU the calling thread last ran on (`sched_getcpu`), and the CPUs
/// it may run on, from `/proc/thread-self`.
#[cfg(target_os = "linux")]
fn this_thread_cpu() -> (usize, String) {
    let stat = std::fs::read_to_string("/proc/thread-self/stat").unwrap();
    // Fields after the parenthesised name; `processor` is field 39.
    let after = &stat[stat.rfind(')').unwrap() + 2..];
    let cpu = after.split(' ').nth(39 - 3).unwrap().parse().unwrap();
    let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
    let allowed = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .unwrap()
        .trim()
        .to_owned();
    (cpu, allowed)
}

/// Each pinned slot's thread runs on its CPU, and the server and the
/// slots report the mapping, for every way to start a server.
#[cfg(target_os = "linux")]
#[test]
fn pinned_slots_run_on_their_cpus() {
    use std::sync::{Arc, Mutex};

    use grpc_compio::server::SlotPlacement;
    let allowed = allowed_cpus();
    let slots = allowed.len().min(2);
    // The last CPUs first: not the order Spread would pick.
    let explicit: Vec<usize> = allowed.iter().rev().take(slots).copied().collect();
    for placement in [
        SlotPlacement::Spread,
        SlotPlacement::Pack,
        SlotPlacement::Explicit(explicit.clone()),
    ] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = {
            let seen = seen.clone();
            move |slot: Slot| {
                let (cpu, allowed) = this_thread_cpu();
                seen.lock()
                    .unwrap()
                    .push((slot.id().index(), slot.cpu(), cpu, allowed));
                who_am_i(slot)
            }
        };
        let per_slot = PerSlot::new(slots).slot_placement(placement.clone());
        let server = per_slot.clone().serve(record.clone()).unwrap();
        // The factories run on the slots, after they are pinned.
        while seen.lock().unwrap().len() < slots {
            std::thread::yield_now();
        }
        let cpus = server.cpus().to_vec();
        assert!(cpus.iter().all(Option::is_some), "{placement:?}: {cpus:?}");
        if let SlotPlacement::Explicit(list) = &placement {
            let expected: Vec<Option<usize>> = list.iter().copied().map(Some).collect();
            assert_eq!(cpus, expected);
        }
        for (index, slot_cpu, ran_on, may_run_on) in seen.lock().unwrap().drain(..) {
            assert_eq!(slot_cpu, cpus[index], "{placement:?}");
            let cpu = slot_cpu.unwrap();
            assert_eq!(ran_on, cpu, "{placement:?}: slot {index} ran elsewhere");
            assert_eq!(may_run_on, cpu.to_string(), "{placement:?}");
        }
        server.shutdown();
        server.join().unwrap();

        // The same through `start`, from a runtime.
        let server = rt::block_on(per_slot.start(record.clone())).unwrap();
        assert_eq!(server.cpus(), &cpus[..]);
        while seen.lock().unwrap().len() < slots {
            std::thread::yield_now();
        }
        for (index, slot_cpu, ran_on, _) in seen.lock().unwrap().drain(..) {
            assert_eq!(slot_cpu, cpus[index]);
            assert_eq!(Some(ran_on), slot_cpu);
        }
        server.shutdown();
        rt::block_on(server.wait()).unwrap();
    }
}

/// A running call and its connection are counted on their slot, without
/// `Server::slot` in the factory, and no longer once the server stops.
#[test]
fn stats_count_open_calls_and_connections() {
    let sleeper = Sleeper::default();
    let server = PerSlot::new(2).serve(sleepers(&sleeper)).unwrap();
    let addr = server.local_addr().unwrap();
    let stats = server.stats();
    let seen = stats.clone();
    let server = rt::block_on(async move {
        let stats = seen;
        let call = rt::spawn(sleep_call(addr));
        sleeper.started().await;
        let calls: u64 = stats.slots().map(|slot| slot.calls_in_flight).sum();
        let connections: u64 = stats.slots().map(|slot| slot.connections).sum();
        assert_eq!((calls, connections), (1, 1), "{stats:?}");
        server.shutdown_with_grace(GRACE);
        let _ = call.await;
        server
    });
    // Once the slots' threads are gone, nothing is open.
    server.join().unwrap();
    let debug = format!("{stats:?}");
    assert!(debug.starts_with("[SlotStats { slot: SlotId(0)"), "{debug}");
    for slot in stats.slots() {
        assert_eq!((slot.connections, slot.calls_in_flight), (0, 0), "{slot:?}");
        assert_eq!((slot.routed_in, slot.routed_out), (0, 0), "{slot:?}");
    }
}
