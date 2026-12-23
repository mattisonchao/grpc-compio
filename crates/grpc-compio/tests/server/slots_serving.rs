//! Serving on several slots, each a thread with its own runtime: where calls
//! run, the CPUs, the shutdown's grace and the counts.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::SlotId;
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Cpus, Grpc, NamedService, Router, Server, Service, Slot, SlotContext, Slots, SlotsHandle,
};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};

use crate::common::{on_slots, stop_slots};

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

/// Where this code runs: its thread's name, as `Slots` names its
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
        assert_eq!(thread, format!("api-{slot}"));
        seen.insert(reply);
        client.inner().close();
    }
    seen
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Slot `slot`'s `WhoAmI` server, listening on `addr`.
fn who_am_i(slot: &SlotContext, addr: SocketAddr) -> Router {
    Server::builder()
        .listen(addr)
        .add_service(WhoAmI { slot: slot.id() })
}

#[test]
fn slots_each_take_connections_and_hold_the_port() {
    rt::test(|| async {
        let handle = Slots::new("api", 4)
            .add_server(|slot| who_am_i(&slot, any()))
            .serve();
        handle.ready().await.unwrap();
        let addr = handle.local_addrs()[0];
        let seen = ask(addr, 64).await;
        if cfg!(target_os = "linux") {
            assert!(
                seen.len() > 1,
                "connections reached several slots: {seen:?}"
            );
        }
        // A plain listener (without SO_REUSEPORT) on the same port fails.
        assert!(std::net::TcpListener::bind(addr).is_err());
        stop_slots(handle).await;
    });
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

/// `count` slots serving `sleeper` on a port the system picks, with this
/// `shutdown_grace`; and the port.
async fn sleepers(
    count: usize,
    sleeper: &Sleeper,
    grace: Option<Duration>,
) -> (SlotsHandle, SocketAddr) {
    let sleeper = sleeper.clone();
    on_slots(count, move |_slot, server| {
        server.shutdown_grace(grace).add_service(sleeper.clone())
    })
    .await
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

/// `shutdown_with_grace` cancels the calls still running once the grace
/// passes, though the servers set none; only the first shutdown counts.
#[test]
fn shutdown_with_grace_cancels_the_calls_still_running() {
    rt::test(|| async {
        let sleeper = Sleeper::default();
        let (handle, addr) = sleepers(2, &sleeper, None).await;
        let call = rt::spawn(sleep_call(addr));
        sleeper.started().await;
        let start = rt::now();
        handle.shutdown_with_grace(GRACE);
        // Too late to count.
        handle.shutdown();
        handle.shutdown_with_grace(Duration::from_secs(3600));
        handle.await.unwrap();
        about_the_grace(rt::now() - start);
        let status = call.await.unwrap();
        assert_eq!(status.code(), grpc_compio::Code::Cancelled, "{status:?}");
    });
}

/// A plain `shutdown` keeps each server's `shutdown_grace`.
#[test]
fn shutdown_keeps_the_servers_grace() {
    rt::test(|| async {
        let sleeper = Sleeper::default();
        let (handle, addr) = sleepers(1, &sleeper, Some(GRACE)).await;
        let call = rt::spawn(sleep_call(addr));
        sleeper.started().await;
        let start = rt::now();
        stop_slots(handle).await;
        about_the_grace(rt::now() - start);
        assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
    });
}

/// The same with a grace, on two servers each holding a call: each gets it
/// in its turn.
#[test]
fn shutdown_with_grace_ends_every_server_in_turn() {
    rt::test(|| async {
        let sleeper = Sleeper::default();
        let serve = |sleeper: Sleeper| {
            move |_slot: SlotContext| Server::builder().listen(any()).add_service(sleeper.clone())
        };
        let handle = Slots::new("api", 2)
            .add_server(serve(sleeper.clone()))
            .add_server(serve(sleeper.clone()))
            .serve();
        handle.ready().await.unwrap();
        let calls: Vec<_> = handle
            .local_addrs()
            .into_iter()
            .map(|addr| rt::spawn(sleep_call(addr)))
            .collect();
        while sleeper.0.load(std::sync::atomic::Ordering::SeqCst) < 2 {
            rt::sleep(Duration::from_millis(1)).await;
        }
        let start = rt::now();
        handle.shutdown_with_grace(GRACE);
        handle.await.unwrap();
        about_the_grace((rt::now() - start) / 2);
        for call in calls {
            assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
        }
    });
}

/// The same on servers that serve a listener of their own on each slot.
#[test]
fn shutdown_with_grace_reaches_servers_on_own_listeners() {
    rt::test(|| async {
        let sleeper = Sleeper::default();
        let service = sleeper.clone();
        let (handle, addrs) = crate::common::on_own_ports(2, move |_slot| {
            Server::builder().add_service(service.clone())
        })
        .await;
        let calls: Vec<_> = addrs
            .into_iter()
            .map(|addr| rt::spawn(sleep_call(addr)))
            .collect();
        while sleeper.0.load(std::sync::atomic::Ordering::SeqCst) < 2 {
            rt::sleep(Duration::from_millis(1)).await;
        }
        let start = rt::now();
        handle.shutdown_with_grace(GRACE);
        handle.await.unwrap();
        about_the_grace(rt::now() - start);
        for call in calls {
            assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
        }
    });
}

/// CPUs that can't be had fail before anything binds.
#[test]
fn impossible_cpus_fail_before_binding() {
    rt::test(|| async {
        // Held throughout, so no other test takes it: a bind would fail
        // with `Error::Bind`, never the configuration error, and nothing
        // can have bound it.
        let held = std::net::TcpListener::bind(any()).unwrap();
        let addr = held.local_addr().unwrap();
        let too_many = Slots::new("api", 100_000)
            .cpus(Cpus::Spread)
            .add_server(move |slot| who_am_i(&slot, addr))
            .serve();
        let ended = too_many.await;
        assert!(matches!(ended, Err(Error::Config(_))), "{ended:?}");
        let no_such = Slot::new("api")
            .cpu(usize::MAX)
            .add_server(move |slot| who_am_i(&slot, addr))
            .serve();
        let ended = no_such.await;
        assert!(matches!(ended, Err(Error::Config(_))), "{ended:?}");
        drop(held);
    });
}

/// Slots on any CPU report none.
#[test]
fn slots_on_any_cpu_have_none() {
    rt::test(|| async {
        let (handle, _) = on_slots(2, |slot, mut server| {
            assert_eq!(slot.cpu(), None);
            server.add_service(WhoAmI { slot: slot.id() })
        })
        .await;
        assert!(handle.stats().slots().all(|slot| slot.cpu.is_none()));
        stop_slots(handle).await;
    });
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

/// Each pinned slot's thread runs on its CPU, and the slots and their stats
/// report it.
#[cfg(target_os = "linux")]
#[test]
fn pinned_slots_run_on_their_cpus() {
    rt::test(|| async {
        let allowed = allowed_cpus();
        let count = allowed.len().min(2);
        // The last CPUs first: not the order Spread would pick.
        let list: Vec<usize> = allowed.iter().rev().take(count).copied().collect();
        for cpus in [Cpus::Spread, Cpus::Pack, Cpus::List(list.clone())] {
            let (sender, seen) = std::sync::mpsc::channel();
            let handle = Slots::new("api", count)
                .cpus(cpus.clone())
                .add_server(move |slot| {
                    let _ = sender.send((slot.id().index(), slot.cpu(), this_thread_cpu()));
                    who_am_i(&slot, any())
                })
                .serve();
            handle.ready().await.unwrap();
            let on: Vec<usize> = handle
                .stats()
                .slots()
                .map(|slot| slot.cpu.expect("pinned"))
                .collect();
            if let Cpus::List(list) = &cpus {
                assert_eq!(&on, list);
            }
            for (index, slot_cpu, (ran_on, may_run_on)) in seen.try_iter() {
                assert_eq!(slot_cpu, Some(on[index]), "{cpus:?}");
                assert_eq!(ran_on, on[index], "{cpus:?}: slot {index} ran elsewhere");
                assert_eq!(may_run_on, on[index].to_string(), "{cpus:?}");
            }
            stop_slots(handle).await;
        }
    });
}

/// A running call and its connection are counted on their slot, and no
/// longer once the slots end.
#[test]
fn stats_count_open_calls_and_connections() {
    rt::test(|| async {
        let sleeper = Sleeper::default();
        let (handle, addr) = sleepers(2, &sleeper, None).await;
        let stats = handle.stats();
        let call = rt::spawn(sleep_call(addr));
        sleeper.started().await;
        let calls: u64 = stats.slots().map(|slot| slot.calls_in_flight).sum();
        let connections: u64 = stats.slots().map(|slot| slot.connections).sum();
        assert_eq!((calls, connections), (1, 1), "{stats:?}");
        handle.shutdown_with_grace(GRACE);
        let _ = call.await;
        handle.await.unwrap();
        let debug = format!("{stats:?}");
        assert!(
            debug.starts_with("SlotsStats { name: ")
                && debug.contains("slots: [SlotStats { slot: SlotId(0)"),
            "{debug}"
        );
        for slot in stats.slots() {
            assert_eq!((slot.connections, slot.calls_in_flight), (0, 0), "{slot:?}");
            assert_eq!((slot.routed_in, slot.routed_out), (0, 0), "{slot:?}");
        }
    });
}
