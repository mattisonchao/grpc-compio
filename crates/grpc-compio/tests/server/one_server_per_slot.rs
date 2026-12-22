//! A slot has one server per port at a time: it takes the hand-offs and
//! steered connections of that port. A second server given a slot and a port
//! that are served now fails with `Error::Config` before it binds or accepts
//! anything, and the first keeps serving. Once a server stops, a new one can
//! serve as its slot on its port. (Several ports on one slot: `slot_lanes`.)

use bytes::Bytes;
use grpc_compio::routing::Slot;
use grpc_compio::server::{Call, Listener, ListenerOptions, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};

use crate::common::placements::{HashPlacement, shard_router};
use crate::common::{Trigger, call, connect, request};

/// Answers every call with OK.
struct Okay;

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

/// A server serving as `slot`, routing by hash or not.
fn on_slot(slot: &Slot, routed: bool) -> Router {
    let server = Server::builder().slot(slot);
    let mut server = if routed {
        server.route_by(HashPlacement::new(slot.count()), shard_router)
    } else {
        server
    };
    server.fallback(Okay)
}

async fn bind() -> Listener {
    on_port("127.0.0.1:0".parse().unwrap()).await
}

/// A listener on `addr` that shares its port (`SO_REUSEPORT`), as a
/// second server on a served port needs.
async fn on_port(addr: std::net::SocketAddr) -> Listener {
    Listener::bind(addr, ListenerOptions::new().reuse_port(true))
        .await
        .unwrap()
}

fn assert_slot_taken(result: Result<(), Error>, slot: u32) {
    match result {
        Err(Error::Config(message)) => assert!(
            message.contains(&format!("slot {slot} of this group already has a server")),
            "the message names the slot: {message}"
        ),
        other => panic!("expected Error::Config, got {other:?}"),
    }
}

/// Serves `router` on a new listener until the returned trigger fires.
async fn serving(
    router: Router,
) -> (
    std::net::SocketAddr,
    Trigger,
    rt::JoinHandle<Result<(), Error>>,
) {
    let listener = bind().await;
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let task = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    // Let it start serving, and so claim its slot.
    rt::sleep(std::time::Duration::from_millis(10)).await;
    (addr, stop, task)
}

async fn answers(addr: std::net::SocketAddr) {
    let mut h2 = connect(addr).await;
    let answer = call(&mut h2, request("/test.Any/Call", &[]), Bytes::new()).await;
    assert_eq!(answer.code(), Code::Ok);
}

#[test]
fn a_second_server_on_a_served_slot_and_port_fails_with_config_error() {
    rt::test(|| async {
        for routed in [false, true] {
            let slots: Vec<Slot> = Slot::group(2).collect();
            let (addr, stop, first) = serving(on_slot(&slots[1], routed)).await;
            // Before binding: an address in use still gives the
            // configuration error, not a bind error.
            assert_slot_taken(on_slot(&slots[1], routed).listen(addr).serve().await, 1);
            assert_slot_taken(
                on_slot(&slots[1].clone(), routed)
                    .listen(addr)
                    .serve_with_shutdown(std::future::ready(()))
                    .await,
                1,
            );
            assert_slot_taken(
                on_slot(&slots[1], routed)
                    .listener(on_port(addr).await)
                    .serve_with_shutdown(std::future::ready(()))
                    .await,
                1,
            );
            // Another slot of the group is free.
            on_slot(&slots[0], routed)
                .listener(bind().await)
                .serve_with_shutdown(std::future::ready(()))
                .await
                .unwrap();
            // The first server keeps serving.
            answers(addr).await;
            stop.fire();
            first.await.unwrap().unwrap();
        }
    });
}

#[test]
fn a_slot_is_free_again_once_its_server_stops() {
    rt::test(|| async {
        let slot = Slot::group(1).next().unwrap();
        for _ in 0..3 {
            let (addr, stop, server) = serving(on_slot(&slot, true)).await;
            answers(addr).await;
            stop.fire();
            server.await.unwrap().unwrap();
        }
        // So is a slot whose second server was refused.
        let (addr, stop, first) = serving(on_slot(&slot, true)).await;
        assert_slot_taken(
            on_slot(&slot, true)
                .listener(on_port(addr).await)
                .serve_with_shutdown(std::future::ready(()))
                .await,
            0,
        );
        stop.fire();
        first.await.unwrap().unwrap();
        let (addr, stop, again) = serving(on_slot(&slot, true)).await;
        answers(addr).await;
        stop.fire();
        again.await.unwrap().unwrap();
    });
}

/// `PerSlot` gives every server its own slot: a server it runs that was
/// given another slot (here, one another server holds) fails the start
/// with `Error::Config` before anything binds, and the other server keeps
/// serving.
#[test]
fn per_slot_servers_given_another_slot_fail_with_config_error() {
    use grpc_compio::server::PerSlot;

    rt::test(|| async {
        let held = Slot::group(1).next().unwrap();
        let (addr, stop, first) = serving(on_slot(&held, false)).await;
        let shared = held.clone();
        let started = PerSlot::new(2)
            .start(move |_slot| [Server::builder().slot(&shared).listen(addr).fallback(Okay)])
            .await;
        match started {
            Err(Error::Config(message)) => assert!(message.contains("another slot"), "{message}"),
            Err(other) => panic!("expected Error::Config, got {other:?}"),
            Ok(_) => panic!("expected Error::Config, but it started"),
        }
        answers(addr).await;
        stop.fire();
        first.await.unwrap().unwrap();
    });
}

/// HTTP/3 checks first too: before binding UDP, and before the missing TLS
/// config would fail it with `Error::Tls`.
#[cfg(feature = "http3")]
#[test]
fn http3_on_a_served_slot_fails_with_config_error() {
    rt::test(|| async {
        let slot = Slot::group(1).next().unwrap();
        let (addr, stop, first) = serving(on_slot(&slot, true)).await;
        assert_slot_taken(on_slot(&slot, true).serve_http3(addr).await, 0);
        answers(addr).await;
        stop.fire();
        first.await.unwrap().unwrap();
    });
}

/// An HTTP/3-only server on a socket of its own takes the lane of its UDP
/// port: on a slot whose TCP server holds that port number, refused.
#[cfg(feature = "http3")]
#[test]
fn an_http3_server_on_its_own_socket_takes_its_ports_lane() {
    rt::test(|| async {
        let slot = Slot::group(1).next().unwrap();
        let (addr, stop, first) = serving(on_slot(&slot, true)).await;
        let socket = std::net::UdpSocket::bind(addr).unwrap();
        assert_slot_taken(
            on_slot(&slot, true)
                .serve_http3_with_socket(socket, std::future::ready(()))
                .await,
            0,
        );
        stop.fire();
        first.await.unwrap().unwrap();
    });
}
