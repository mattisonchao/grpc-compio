//! `Slots` and `Slot` with `add_server`: every slot makes every server, all
//! bind and start together, and stop together.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use futures_util::join;
use grpc_compio::server::{
    Call, HandlerPanics, Listener, MailErrorKind, Mailbox, Router, Server, Service, Slot,
    SlotContext, Slots, SlotsHandle,
};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};

use super::slot_lanes::ask_at;
use crate::common::placements::{HashPlacement, shard_router};
use crate::common::{HeldPort, Trigger};

/// Answers OK with its label (`slot/name`) in the status message.
struct Labeled(String);

impl Service for Labeled {
    async fn call(&self, _call: Call) -> Status {
        Status::ok(self.0.clone())
    }
}

/// Slot `slot`'s server named `name` on `addr`, routing by hash.
pub(super) fn labeled<M>(slot: &SlotContext<M>, name: &str, addr: SocketAddr) -> Router {
    Server::builder()
        .listen(addr)
        .route_by(HashPlacement::new(slot.count()), shard_router)
        .fallback(Labeled(format!("{}/{name}", slot.id())))
}

pub(super) fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// An address on a port nothing holds now.
pub(super) fn free_addr() -> SocketAddr {
    let probe = std::net::TcpListener::bind(any()).unwrap();
    probe.local_addr().unwrap()
}

/// `handle`'s end, which must come within `limit`.
pub(super) async fn end_within<M, N>(
    handle: SlotsHandle<M, N>,
    limit: Duration,
) -> Result<(), Error> {
    rt::timeout(limit, handle).await.expect("the slots end")
}

const SOON: Duration = Duration::from_secs(5);

pub(super) async fn stop<M, N>(handle: SlotsHandle<M, N>) {
    handle.shutdown();
    end_within(handle, SOON).await.unwrap();
}

pub(super) fn expect_config(ended: Result<(), Error>, says: &str) {
    match ended {
        Err(Error::Config(message)) => assert!(message.contains(says), "{message}"),
        other => panic!("expected Error::Config ({says}), got {other:?}"),
    }
}

/// Every slot answers at `addr` as its server `name`.
async fn every_slot_answers(addr: SocketAddr, slots: u32, name: &str) {
    for slot in 0..slots {
        let status = ask_at(addr, slot, None).await;
        assert_eq!(status.message(), format!("{slot}/{name}"));
    }
}

/// Waits until `flag` is set.
pub(super) async fn set(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        rt::sleep(Duration::from_millis(1)).await;
    }
}

// Starting together.

#[test]
fn four_slots_share_port_zero() {
    rt::block_on(async {
        let handle = Slots::new("api", 4)
            .add_server(|slot| labeled(&slot, "A", any()))
            .serve();
        handle.ready().await.unwrap();
        let addrs = handle.local_addrs();
        assert_eq!(addrs.len(), 1, "{addrs:?}");
        assert_ne!(addrs[0].port(), 0);
        every_slot_answers(addrs[0], 4, "A").await;
        stop(handle).await;
    });
}

/// Servers are matched by `add_server` order: two on port 0 get a port each.
#[test]
fn two_port_zero_servers_get_a_port_each() {
    rt::block_on(async {
        let handle = Slots::new("api", 3)
            .add_server(|slot| labeled(&slot, "A", any()))
            .add_server(|slot| labeled(&slot, "B", any()))
            .serve();
        handle.ready().await.unwrap();
        let addrs = handle.local_addrs();
        assert_eq!(addrs.len(), 2, "{addrs:?}");
        every_slot_answers(addrs[0], 3, "A").await;
        every_slot_answers(addrs[1], 3, "B").await;
        stop(handle).await;
    });
}

#[test]
fn nothing_accepts_until_the_last_slot_is_ready() {
    rt::block_on(async {
        let held = HeldPort::new().await;
        let addr = held.addr;
        let last = Arc::new(AtomicBool::new(false));
        let go = last.clone();
        let handle = Slots::new("api", 4)
            .add_server(move |slot| {
                let go = go.clone();
                async move {
                    if slot.id().get() == 2 {
                        set(&go).await;
                    }
                    Ok(labeled(&slot, "A", addr))
                }
            })
            .serve();
        for _ in 0..20 {
            let refused = rt::TcpStream::connect(addr).await;
            assert!(refused.is_err(), "a slot listens before slot 2 is there");
            rt::sleep(Duration::from_millis(10)).await;
        }
        let ready = rt::timeout(Duration::from_millis(20), handle.ready()).await;
        assert!(ready.is_err(), "not ready");
        last.store(true, Ordering::Release);
        handle.ready().await.unwrap();
        every_slot_answers(addr, 4, "A").await;
        stop(handle).await;
    });
}

/// From the first connection a client gets, a call for a key any other slot
/// owns runs there, on either port.
#[test]
fn the_first_calls_are_handed_off() {
    rt::block_on(async {
        for round in 0..30 {
            let held = (HeldPort::new().await, HeldPort::new().await);
            let (a, b) = (held.0.addr, held.1.addr);
            let handle = Slots::new("api", 4)
                .add_server(move |slot| labeled(&slot, "A", a))
                .add_server(move |slot| labeled(&slot, "B", b))
                .serve();
            let port = |addr: SocketAddr, name: &'static str| async move {
                while rt::TcpStream::connect(addr).await.is_err() {
                    rt::yield_now().await;
                }
                for owner in 0..4 {
                    let key = HashPlacement::new(4).key_on(owner);
                    let status = ask_at(addr, (owner + 1) % 4, Some(key)).await;
                    assert_eq!(
                        (status.code(), status.message()),
                        (Code::Ok, format!("{owner}/{name}").as_str()),
                        "round {round}"
                    );
                }
            };
            join!(port(a, "A"), port(b, "B"));
            stop(handle).await;
        }
    });
}

/// Blocks its slot's thread for each message.
struct Blocker;

impl Mailbox for Blocker {
    type Message = Arc<AtomicBool>;

    async fn on_message(&self, _slot: &SlotContext<Self>, blocks: Arc<AtomicBool>) {
        blocks.store(true, Ordering::Release);
        std::thread::sleep(Duration::from_millis(400));
        // Lets what other slots woke meanwhile run, such as the slot's inbox,
        // before the slot goes on to its servers.
        rt::yield_now().await;
    }
}

/// Slot 1's thread is busy while the sockets are bound, so its server isn't
/// there yet. The others don't accept, and hand it a call, before it is.
#[test]
fn no_slot_accepts_before_all_take_hand_offs() {
    rt::block_on(async {
        let held = HeldPort::new().await;
        let addr = held.addr;
        let last = Arc::new(AtomicBool::new(false));
        let go = last.clone();
        let handle = Slots::new("api", 3)
            .mailbox(|_slot| Blocker)
            .add_server(move |slot| {
                let go = go.clone();
                async move {
                    if slot.id().get() == 2 {
                        set(&go).await;
                    }
                    Ok(labeled(&slot, "A", addr))
                }
            })
            .serve();
        // Slots 0 and 1 have made their servers.
        rt::sleep(Duration::from_millis(100)).await;
        let blocks = Arc::new(AtomicBool::new(false));
        handle.mailbox(1).mail(blocks.clone()).await.unwrap();
        set(&blocks).await;
        last.store(true, Ordering::Release);
        while rt::TcpStream::connect(addr).await.is_err() {
            rt::sleep(Duration::from_millis(1)).await;
        }
        let key = HashPlacement::new(3).key_on(1);
        let status = ask_at(addr, 0, Some(key)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "1/A"));
        stop(handle).await;
    });
}

// A failure stops all.

/// How slot 1 of three fails.
#[derive(Clone, Copy, Debug)]
enum Failure {
    Error,
    Panic,
}

/// Three slots, slot 1's closure failing as `failure` says, while slot 2 is
/// still busy making its server.
async fn failing(failure: Failure) -> Result<(), Error> {
    let started = Instant::now();
    let handle = Slots::new("api", 3)
        .add_server(move |slot| async move {
            match (slot.id().get(), failure) {
                (1, Failure::Error) => Err("no disk")?,
                (1, Failure::Panic) => panic!("as the test asks"),
                (2, _) => std::future::pending::<()>().await,
                _ => {}
            }
            Ok(labeled(&slot, "A", any()))
        })
        .serve();
    assert!(handle.ready().await.is_err());
    let ended = end_within(handle, SOON).await;
    assert!(started.elapsed() < Duration::from_secs(1), "promptly");
    ended
}

#[test]
fn a_closure_that_fails_stops_all() {
    let ended = rt::block_on(failing(Failure::Error)).unwrap_err();
    assert_eq!(ended.to_string(), "no disk");
    let ended = rt::block_on(failing(Failure::Panic)).unwrap_err();
    assert_eq!(ended.to_string(), "slot api-1 panicked");
}

struct Panics;

impl Service for Panics {
    async fn call(&self, _call: Call) -> Status {
        panic!("as the test asks")
    }
}

/// A slot that fails while all serve stops the others; the call that never
/// ends on another slot gets its server's grace.
#[test]
fn a_slot_that_fails_while_serving_stops_all() {
    rt::block_on(async {
        let handle = Slots::new("api", 3)
            .add_server(|slot| labeled(&slot, "A", any()))
            .add_server(|_slot| {
                Server::builder()
                    .listen(any())
                    .route_by(HashPlacement::new(3), shard_router)
                    .handler_panics(HandlerPanics::Propagate)
                    .fallback(Panics)
            })
            .serve();
        handle.ready().await.unwrap();
        let addr = handle.local_addrs()[1];
        let _ = ask_at(addr, 1, None).await;
        let ended = end_within(handle, SOON).await.unwrap_err();
        assert_eq!(ended.to_string(), "slot api-1 panicked");
    });
}

/// Nor does it take mail once it is left behind.
#[test]
fn a_blocked_slot_does_not_hold_the_error_back() {
    rt::block_on(async {
        let blocked = Arc::new(AtomicBool::new(false));
        let handle = Slots::new("api", 2)
            .mailbox(|_slot| Blocker)
            .add_server(move |slot| {
                let blocked = blocked.clone();
                async move {
                    if slot.id().get() == 0 {
                        blocked.store(true, Ordering::Release);
                        std::thread::sleep(Duration::from_secs(60));
                    }
                    set(&blocked).await;
                    Err::<Router, _>("slot 1 fails".into())
                }
            })
            .serve();
        let blocked = handle.mailbox(0);
        let ended = end_within(handle, Duration::from_secs(20)).await;
        assert_eq!(ended.unwrap_err().to_string(), "slot 1 fails");
        let refused = blocked.try_mail(Arc::default()).unwrap_err();
        assert_eq!(refused.kind(), MailErrorKind::Stopped);
    });
}

#[test]
fn a_port_in_use_fails_every_slot() {
    rt::block_on(async {
        let held = std::net::TcpListener::bind(any()).unwrap();
        let addr = held.local_addr().unwrap();
        let started = Instant::now();
        let handle = Slots::new("api", 3)
            .add_server(move |slot| labeled(&slot, "A", addr))
            .serve();
        assert!(matches!(handle.ready().await, Err(Error::Bind { .. })));
        let ended = end_within(handle, SOON).await;
        assert!(matches!(ended, Err(Error::Bind { .. })), "{ended:?}");
        // Once the port has had its second to come free (a killed server's
        // sockets close a moment late), not after a wait for the others.
        let took = started.elapsed();
        assert!(took < Duration::from_millis(1900), "{took:?}");
    });
}

/// `ready` says whether they all served, also once they stopped.
#[test]
fn slots_that_served_were_ready() {
    rt::block_on(async {
        let mut handle = Slots::new("api", 2)
            .add_server(|slot| labeled(&slot, "A", any()))
            .serve();
        handle.ready().await.unwrap();
        handle.shutdown();
        handle.ready().await.unwrap();
        (&mut handle).await.unwrap();
        handle.ready().await.unwrap();

        let never = Slots::new("api", 2)
            .add_server(|slot| async move {
                std::future::pending::<()>().await;
                Ok(labeled(&slot, "A", any()))
            })
            .serve();
        never.shutdown();
        expect_config(never.ready().await, "before all of them served");
    });
}

// Mistakes.

#[test]
fn settings_that_cannot_work_are_config_errors() {
    rt::block_on(async {
        let addrs = [free_addr(), free_addr()];
        let different = Slots::new("api", 2)
            .add_server(move |slot| labeled(&slot, "A", addrs[slot.id().index()]))
            .serve();
        let ended = end_within(different, SOON).await;
        expect_config(ended, "it must be the same on every slot");

        let addr = free_addr();
        let twice = Slots::new("api", 2)
            .add_server(move |slot| labeled(&slot, "A", addr))
            .add_server(move |slot| labeled(&slot, "B", addr))
            .serve();
        expect_config(end_within(twice, SOON).await, "two servers listen on port");

        let nowhere = Slots::new("api", 2)
            .add_server(|_slot| Server::builder().fallback(Labeled(String::new())))
            .serve();
        expect_config(end_within(nowhere, SOON).await, "nothing to serve on");

        let empty = Slots::new("api", 2).serve();
        expect_config(end_within(empty, SOON).await, "nothing to run");
        let none = Slots::new("api", 0)
            .add_server(|slot| labeled(&slot, "A", any()))
            .serve();
        expect_config(end_within(none, SOON).await, "at least one slot");
        for name in ["", "a\0b"] {
            let set = Slots::new(name, 2)
                .add_server(|slot| labeled(&slot, "A", any()))
                .serve();
            expect_config(end_within(set, SOON).await, "name");
        }
    });
}

// Stopping.

/// Each port hands off on its own, and the calls are counted.
#[test]
fn calls_are_handed_off_on_their_port_and_counted() {
    rt::block_on(async {
        let handle = Slots::new("api", 4)
            .add_server(|slot| labeled(&slot, "A", any()))
            .add_server(|slot| labeled(&slot, "B", any()))
            .serve();
        handle.ready().await.unwrap();
        let addrs = handle.local_addrs();
        let key = HashPlacement::new(4).key_on(3);
        assert_eq!(ask_at(addrs[0], 0, Some(key)).await.message(), "3/A");
        assert_eq!(ask_at(addrs[1], 1, Some(key)).await.message(), "3/B");
        let stats = handle.stats();
        let routed: Vec<u64> = stats.slots().map(|slot| slot.routed_in).collect();
        assert_eq!(routed, [0, 0, 0, 2]);
        stop(handle).await;
    });
}

/// Answers once told to.
struct Held(Arc<AtomicBool>, Arc<AtomicBool>);

impl Service for Held {
    async fn call(&self, _call: Call) -> Status {
        self.0.store(true, Ordering::Release);
        set(&self.1).await;
        Status::ok("held")
    }
}

/// Slots with server A, whose calls wait for the flag returned, then B.
async fn held_then_b(failing: bool) -> (SlotsHandle, [SocketAddr; 2], Arc<AtomicBool>) {
    let (called, finish) = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
    let held = (called.clone(), finish.clone());
    let handle = Slots::new("api", 3)
        .add_server(move |_slot| {
            Server::builder()
                .listen(any())
                .shutdown_grace(failing.then_some(Duration::from_millis(100)))
                .route_by(HashPlacement::new(3), shard_router)
                .fallback(Held(held.0.clone(), held.1.clone()))
        })
        .add_server(move |slot| match failing {
            false => labeled(&slot, "B", any()),
            true => Server::builder()
                .listen(any())
                .route_by(HashPlacement::new(3), shard_router)
                .handler_panics(HandlerPanics::Propagate)
                .fallback(Panics),
        })
        .serve();
    handle.ready().await.unwrap();
    let addrs = handle.local_addrs();
    let a = addrs[0];
    rt::spawn(async move { ask_at(a, 1, None).await }).detach();
    set(&called).await;
    (handle, [a, addrs[1]], finish)
}

/// Waits until nothing listens on `addr`.
async fn closed(addr: SocketAddr) {
    let closed = async {
        while rt::TcpStream::connect(addr).await.is_ok() {
            rt::sleep(Duration::from_millis(2)).await;
        }
    };
    rt::timeout(SOON, closed).await.expect("it closes");
}

/// A shutdown stops the servers in `add_server` order: while a slow call
/// holds A up on slot 1, B serves on every slot, hand-offs too.
#[test]
fn a_shutdown_stops_each_server_everywhere_before_the_next() {
    rt::block_on(async {
        let (mut handle, [a, b], finish) = held_then_b(false).await;
        handle.shutdown();
        closed(a).await;
        for _ in 0..3 {
            every_slot_answers(b, 3, "B").await;
            let key = HashPlacement::new(3).key_on(2);
            assert_eq!(ask_at(b, 0, Some(key)).await.message(), "2/B");
            rt::sleep(Duration::from_millis(30)).await;
        }
        let ended = rt::timeout(Duration::from_millis(10), &mut handle).await;
        assert!(ended.is_err(), "A's call still runs");
        finish.store(true, Ordering::Release);
        end_within(handle, SOON).await.unwrap();
        closed(b).await;
    });
}

/// After a failure there is no order: B doesn't wait for A's slow call,
/// which gets A's grace.
#[test]
fn a_failure_stops_every_server_at_once() {
    rt::block_on(async {
        let (handle, [_, b], _finish) = held_then_b(true).await;
        let _ = ask_at(b, 0, None).await;
        let ended = end_within(handle, Duration::from_secs(2)).await;
        assert_eq!(ended.unwrap_err().to_string(), "slot api-0 panicked");
    });
}

/// Dropping the handle is a graceful shutdown: no new connections, and the
/// call in flight finishes.
#[test]
fn dropping_the_handle_shuts_down_gracefully() {
    rt::block_on(async {
        let (called, finish) = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
        let held = (called.clone(), Arc::clone(&finish));
        let handle = Slots::new("api", 2)
            .add_server(move |_slot| {
                Server::builder()
                    .listen(any())
                    .route_by(HashPlacement::new(2), shard_router)
                    .fallback(Held(held.0.clone(), held.1.clone()))
            })
            .serve();
        handle.ready().await.unwrap();
        let addr = handle.local_addrs()[0];
        let call = rt::spawn(async move { ask_at(addr, 0, None).await });
        set(&called).await;
        drop(handle);
        let gone = async {
            while rt::TcpStream::connect(addr).await.is_ok() {
                rt::sleep(Duration::from_millis(5)).await;
            }
        };
        rt::timeout(SOON, gone).await.expect("it stops accepting");
        finish.store(true, Ordering::Release);
        assert_eq!(call.await.unwrap().message(), "held");
    });
}

/// Code that panics with the handle in its hands stops the slots as it drops
/// it, and no more than that.
#[test]
fn a_panic_with_the_handle_shuts_down() {
    let (sender, addr) = std::sync::mpsc::channel();
    let caller = std::thread::spawn(move || {
        rt::block_on(async move {
            let handle = Slots::new("api", 2)
                .add_server(|slot| labeled(&slot, "A", any()))
                .serve();
            handle.ready().await.unwrap();
            sender.send(handle.local_addrs()[0]).unwrap();
            panic!("as the test asks");
        });
    });
    assert!(caller.join().is_err());
    let addr = addr.recv().unwrap();
    rt::block_on(async {
        let gone = async {
            while rt::TcpStream::connect(addr).await.is_ok() {
                rt::sleep(Duration::from_millis(5)).await;
            }
        };
        rt::timeout(SOON, gone).await.expect("the slots stop");
    });
}

#[test]
fn a_shutdown_ends_a_slot_still_starting() {
    rt::block_on(async {
        let handle = Slots::new("api", 2)
            .add_server(|slot| async move {
                if slot.id().get() == 1 {
                    std::future::pending::<()>().await;
                }
                Ok(labeled(&slot, "A", any()))
            })
            .serve();
        rt::sleep(Duration::from_millis(50)).await;
        stop(handle).await;
    });
}

// One slot, listeners of one's own, names, and no slots.

#[test]
fn one_slot_takes_closures_that_run_once() {
    rt::block_on(async {
        let once = String::from("moved in");
        let handle = Slot::new("control")
            .add_server(move |slot| {
                assert_eq!(std::thread::current().name(), Some("control"));
                assert_eq!((slot.id().get(), slot.count()), (0, 1));
                drop(once);
                labeled(&slot, "A", any())
            })
            .serve();
        handle.ready().await.unwrap();
        every_slot_answers(handle.local_addrs()[0], 1, "A").await;
        stop(handle).await;
    });
}

/// Each slot listens on a port of its own, made in the async closure.
#[test]
fn slots_serve_listeners_of_their_own() {
    rt::block_on(async {
        let (sender, addrs) = std::sync::mpsc::channel();
        let handle = Slots::new("api", 2)
            .add_server(move |slot| {
                let sender = sender.clone();
                async move {
                    let listener = Listener::bind(any(), Default::default()).await?;
                    sender.send((slot.id().get(), listener.local_addr()?))?;
                    let name = Labeled(format!("{}/own", slot.id()));
                    Ok(Server::builder().listener(listener).fallback(name))
                }
            })
            .serve();
        handle.ready().await.unwrap();
        assert!(handle.local_addrs().is_empty());
        for (slot, addr) in addrs.try_iter() {
            let mut h2 = crate::common::connect(addr).await;
            let status = super::slot_lanes::ask(&mut h2, None).await;
            assert_eq!(status.message(), format!("{slot}/own"));
        }
        stop(handle).await;
    });
}

/// The kernel's name of a slot's thread keeps the slot's number, and errors
/// have the full name.
#[test]
fn long_names_keep_the_slot_number() {
    rt::block_on(async {
        let handle = Slots::new("a-long-service-name", 2)
            .add_server(|slot| {
                #[cfg(target_os = "linux")]
                {
                    let comm = std::fs::read_to_string("/proc/thread-self/comm")?;
                    assert_eq!(comm.trim_end(), format!("a-long-servic-{}", slot.id()));
                }
                assert!(slot.id().get() == 0, "slot 1 panics");
                Ok::<_, grpc_compio::BoxError>(labeled(&slot, "A", any()))
            })
            .serve();
        assert!(format!("{handle:?}").contains("a-long-service-name-1"));
        let ended = end_within(handle, SOON).await.unwrap_err();
        assert_eq!(ended.to_string(), "slot a-long-service-name-1 panicked");
    });
}

#[test]
fn a_server_without_slots_serves_on_the_callers_runtime() {
    rt::block_on(async {
        // A port picked free can be another test's by the time the server
        // binds it (a server without slots binds no `SO_REUSEPORT` group a
        // `HeldPort` could join). It binds on the serve future's first poll:
        // failing there, it is tried again on another port.
        let stop = Trigger::default();
        let mut clashes = 0;
        let (addr, task) = loop {
            let addr = free_addr();
            let router = Server::builder()
                .listen(addr)
                .fallback(Labeled("one".into()));
            let mut serving = Box::pin(router.serve_with_shutdown(stop.clone().wait()));
            match std::future::poll_fn(|cx| Poll::Ready(serving.as_mut().poll(cx))).await {
                Poll::Pending => break (addr, rt::spawn(serving)),
                Poll::Ready(Err(Error::Bind { source, .. }))
                    if source.kind() == std::io::ErrorKind::AddrInUse && clashes < 100 =>
                {
                    clashes += 1;
                }
                Poll::Ready(ended) => panic!("serving ended at once: {ended:?}"),
            }
        };
        while rt::TcpStream::connect(addr).await.is_err() {
            rt::sleep(Duration::from_millis(2)).await;
        }
        stop.fire();
        task.await.unwrap().unwrap();

        // On a listener of its own, which serves one server.
        let listener = Listener::bind(any(), Default::default()).await.unwrap();
        let mut server = Server::builder().listener(listener);
        let first = server.fallback(Labeled("one".into()));
        let second = server.fallback(Labeled("two".into()));
        first.serve_with_shutdown(async {}).await.unwrap();
        expect_config(second.serve().await, "listener already");
        let nowhere = Server::builder().fallback(Labeled("none".into()));
        expect_config(nowhere.serve().await, "nothing to serve on");
    });
}

#[test]
fn serve_outside_a_runtime_says_so() {
    let router = Server::builder()
        .listen(any())
        .fallback(Labeled(String::new()));
    let served = futures_util::FutureExt::now_or_never(router.serve());
    expect_config(served.expect("fails at once"), "compio runtime");
}
