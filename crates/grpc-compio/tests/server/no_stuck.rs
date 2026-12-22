//! No slot gets stuck: a slot whose start never finishes doesn't keep the
//! others from serving, a server that stops doesn't stop the others on its
//! slot or close the slot's inbox, a shutdown with a grace always ends, and
//! a factory still running at the shutdown doesn't hold `join` (#220).

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::Slot;
use grpc_compio::server::{Call, Listener, ListenerOptions, PerSlot, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};

use super::slot_lanes::{ask, ask_at};
use crate::common::Trigger;
use crate::common::placements::{HashPlacement, shard_router};

/// Answers OK with its label in the status message; `Sleep` never ends.
struct Labeled(String);

impl Service for Labeled {
    async fn call(&self, call: Call) -> Status {
        if call.path().ends_with("/Sleep") {
            std::future::pending::<()>().await;
        }
        assert!(!call.path().ends_with("/Panic"), "the handler panics");
        Status::ok(self.0.clone())
    }
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn labeled(slot: &Slot, name: &str, addr: SocketAddr) -> Router {
    Server::builder()
        .listen(addr)
        .route_by(HashPlacement::new(slot.count()), shard_router)
        .fallback(Labeled(format!("{}/{name}", slot.id())))
}

/// Blocks the calling thread until `release` fires (a closure that "never"
/// returns, but lets the test clean up).
fn blocked(release: &Arc<Mutex<mpsc::Receiver<()>>>) {
    let _ = release.lock().unwrap().recv();
}

/// Slot 1's closure never returns: the start gives up on it after the
/// startup timeout, slot 0 serves, and `join` reports slot 1 without
/// waiting for it.
#[test]
fn a_slot_whose_closure_never_returns_is_left_behind() {
    let (release, wait) = mpsc::channel::<()>();
    let wait = Arc::new(Mutex::new(wait));
    let started = std::time::Instant::now();
    let server = PerSlot::new(2)
        .startup_timeout(Duration::from_millis(500))
        .serve(move |slot| {
            if slot.id().get() == 1 {
                blocked(&wait);
            }
            [labeled(&slot, "A", any())]
        })
        .expect("slot 0 serves");
    assert!(started.elapsed() < Duration::from_secs(10));
    let addr = server.local_addr().unwrap();
    rt::block_on(async {
        let mut send = crate::common::connect(addr).await;
        let status = ask(&mut send, None).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "0/A"));
    });
    server.shutdown();
    match server.join() {
        Err(Error::Config(message)) => assert!(message.contains("slot 1"), "{message}"),
        other => panic!("expected slot 1's error, got {other:?}"),
    }
    drop(release);
}

/// Slot 0 names the ports: when its closure never returns, the start fails
/// after the startup timeout instead of waiting forever.
#[test]
fn a_start_whose_first_slot_never_gets_ready_fails() {
    let (release, wait) = mpsc::channel::<()>();
    let wait = Arc::new(Mutex::new(wait));
    let started = std::time::Instant::now();
    let error = PerSlot::new(2)
        .startup_timeout(Duration::from_millis(300))
        .serve(move |slot| {
            if slot.id().get() == 0 {
                blocked(&wait);
            }
            [labeled(&slot, "A", any())]
        })
        .expect_err("slot 0 never gets ready");
    assert!(
        matches!(&error, Error::Config(message) if message.contains("slot 0")),
        "{error:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(10));
    drop(release);
}

/// A `serve_with` factory still running at the shutdown is dropped, and
/// `join` returns (#220).
#[test]
fn a_factory_still_running_at_the_shutdown_does_not_hold_join() {
    let server = PerSlot::new(2)
        .serve_with(|slot| async move {
            if slot.id().get() == 1 {
                std::future::pending::<()>().await;
            }
            let listener = Listener::bind(any(), ListenerOptions::new()).await?;
            Ok((Server::builder().fallback(Labeled(String::new())), listener))
        })
        .unwrap();
    std::thread::sleep(Duration::from_millis(100));
    server.shutdown();
    let (done, joined) = mpsc::channel();
    std::thread::spawn(move || done.send(server.join()).unwrap());
    joined
        .recv_timeout(Duration::from_secs(10))
        .expect("join returns")
        .unwrap();
}

/// Both servers of every slot hold a call that never ends: a shutdown with
/// a grace cancels both, on every server, and `join` returns.
#[test]
fn a_shutdown_with_a_grace_ends_every_server() {
    let server = PerSlot::new(2)
        .serve(|slot| [labeled(&slot, "A", any()), labeled(&slot, "B", any())])
        .unwrap();
    let addrs = server.local_addrs().to_vec();
    let (calls, ended) = mpsc::channel();
    for addr in addrs {
        let calls = calls.clone();
        std::thread::spawn(move || {
            rt::block_on(async move {
                let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
                let client = Client::new(endpoint.connect_lazy());
                let ended = client
                    .unary(
                        grpc_compio::Request::new(()),
                        "/test.Any/Sleep",
                        ProstCodec::<(), ()>::default(),
                    )
                    .await;
                let _ = calls.send(ended.map(|_| ()).map_err(|status| status.code()));
            });
        });
    }
    std::thread::sleep(Duration::from_millis(200));
    let started = std::time::Instant::now();
    server.shutdown_with_grace(Duration::from_millis(200));
    server.join().unwrap();
    assert!(started.elapsed() < Duration::from_secs(10));
    for _ in 0..2 {
        let ended = ended
            .recv_timeout(Duration::from_secs(10))
            .expect("the call ends");
        assert!(
            matches!(ended, Err(Code::Cancelled | Code::Unavailable)),
            "{ended:?}"
        );
    }
}

/// A server of a slot that stops (its listener ends) leaves the slot's
/// other server serving, and the slot's inbox open: a call handed to the
/// slot on the other server's port still runs there.
#[test]
fn a_server_that_stops_leaves_the_slots_other_servers_and_inbox() {
    rt::test(|| async {
        let slots: Vec<Slot> = Slot::group(2).collect();
        let route = |slot: &Slot, name: &str| {
            Server::builder()
                .slot(slot)
                .route_by(HashPlacement::new(2), shard_router)
                .fallback(Labeled(format!("{}/{name}", slot.id())))
        };
        let shared = |addr| async move {
            Listener::bind(addr, ListenerOptions::new().reuse_port(true))
                .await
                .unwrap()
        };
        let b0 = shared(any()).await;
        let port_b = b0.local_addr().unwrap();
        let stop = Trigger::default();
        let mut running = Vec::new();
        for (slot, listener) in [(0, b0), (1, shared(port_b).await)] {
            running.push(rt::spawn(
                route(&slots[slot], "B")
                    .listener(listener)
                    .serve_with_shutdown(stop.clone().wait()),
            ));
        }
        // Slot 1's portless server: its stream of connections fails, then ends.
        let incoming = futures_util::stream::iter([Err::<rt::TcpStream, _>(
            std::io::Error::other("the listener broke"),
        )]);
        let failed = route(&slots[1], "P")
            .listener(Listener::from_incoming(incoming))
            .serve()
            .await;
        let _ = failed;
        rt::sleep(Duration::from_millis(20)).await;
        let key = HashPlacement::new(2).key_on(1);
        let status = ask_at(port_b, 0, Some(key)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "1/B"));
        stop.fire();
        for task in running {
            task.await.unwrap().unwrap();
        }
    });
}

/// Starts 4 slots whose slot 1 never gets ready; `release` lets its
/// closure return at the end of the test.
fn with_a_stuck_slot() -> (grpc_compio::server::PerSlotServer, mpsc::Sender<()>) {
    let (release, wait) = mpsc::channel::<()>();
    let wait = Arc::new(Mutex::new(wait));
    let server = PerSlot::new(4)
        .startup_timeout(Duration::from_millis(300))
        .serve(move |slot| {
            if slot.id().get() == 1 {
                blocked(&wait);
            }
            [labeled(&slot, "A", any())]
        })
        .expect("the other slots serve");
    (server, release)
}

/// A slot given up on holds no socket: no connection lands on it and hangs.
#[test]
fn an_abandoned_slot_takes_no_connections() {
    let (server, release) = with_a_stuck_slot();
    let addr = server.local_addr().unwrap();
    rt::block_on(async {
        for _ in 0..40 {
            let answered = rt::timeout(Duration::from_secs(5), async {
                let mut send = crate::common::connect(addr).await;
                ask(&mut send, None).await
            })
            .await
            .expect("a connection to a live slot, answered");
            assert_eq!(answered.code(), Code::Ok);
        }
    });
    server.shutdown();
    let _ = server.join();
    drop(release);
}

/// A call for a key the abandoned slot owns ends `Unavailable` at once,
/// instead of waiting in an inbox nobody drains.
#[test]
fn a_hand_off_to_an_abandoned_slot_is_unavailable() {
    let (server, release) = with_a_stuck_slot();
    let addr = server.local_addr().unwrap();
    let key = HashPlacement::new(4).key_on(1);
    rt::block_on(async {
        let status = rt::timeout(Duration::from_secs(5), async {
            let mut send = crate::common::connect(addr).await;
            ask(&mut send, Some(key)).await
        })
        .await
        .expect("the call ends");
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    });
    server.shutdown();
    let _ = server.join();
    drop(release);
}

/// A port in use fails the start at once: the slots stop right away
/// rather than after the abort's wait.
#[test]
fn a_port_in_use_fails_the_start_at_once() {
    let held = std::net::TcpListener::bind(any()).unwrap();
    let addr = held.local_addr().unwrap();
    let started = std::time::Instant::now();
    let error = PerSlot::new(2)
        .serve(move |slot| [labeled(&slot, "A", addr)])
        .expect_err("the port is held");
    assert!(matches!(error, Error::Bind { .. }), "{error:?}");
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "returned after {:?}",
        started.elapsed()
    );
}

/// `HandlerPanics::Propagate` stops the whole slot, every server on it.
#[test]
fn a_propagated_panic_stops_every_server_of_the_slot() {
    use grpc_compio::server::HandlerPanics;
    let server = PerSlot::new(1)
        .serve(|slot| {
            [
                Server::builder()
                    .listen(any())
                    .handler_panics(HandlerPanics::Propagate)
                    .fallback(Labeled(format!("{}/A", slot.id()))),
                Server::builder()
                    .listen(any())
                    .fallback(Labeled(format!("{}/B", slot.id()))),
            ]
        })
        .unwrap();
    let addrs = server.local_addrs().to_vec();
    rt::block_on(async {
        let mut send = crate::common::connect(addrs[0]).await;
        let answer = crate::common::call(
            &mut send,
            crate::common::request("/test.Any/Panic", &[]),
            bytes::Bytes::new(),
        )
        .await;
        assert_eq!(answer.code(), Code::Unknown);
    });
    let (done, joined) = mpsc::channel();
    std::thread::spawn(move || done.send(server.join()).unwrap());
    let joined = joined
        .recv_timeout(Duration::from_secs(10))
        .expect("the slot stops without a shutdown");
    // The slot, and so port B's server with it, stopped by itself.
    assert!(joined.is_err(), "the panic is the slot's error");
}
