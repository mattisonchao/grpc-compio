//! Slot lanes: several servers serve as one slot, one per listening port.
//! A call handed between slots, or a connection steered with
//! `CONNECT slot-K`, stays on the port it arrived on; a second server on
//! the same slot and port fails with `Error::Config`.
//!
//! The servers of both slots run on the test's thread. Each port is shared
//! by the slots' servers with `SO_REUSEPORT`, and a test picks the
//! accepting slot by steering to it.

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::routing::Slot;
use grpc_compio::server::{Call, Listener, ListenerOptions, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::common::placements::{HashPlacement, shard_router};
use crate::common::{Trigger, call, request};

/// The calls each server ran, by its label (`slot/port`).
type Seen = Rc<RefCell<HashMap<String, u32>>>;

/// Answers OK with its label in the status message, and counts the call.
struct Labeled {
    label: String,
    seen: Seen,
    /// The slot's state, shared by its servers on every port.
    shared: Rc<RefCell<u64>>,
}

impl Service for Labeled {
    async fn call(&self, _call: Call) -> Status {
        *self
            .seen
            .borrow_mut()
            .entry(self.label.clone())
            .or_default() += 1;
        *self.shared.borrow_mut() += 1;
        Status::ok(self.label.clone())
    }
}

/// Two slots' worth of servers, routing by hash, all on this thread.
struct Lanes {
    slots: Vec<Slot>,
    seen: Seen,
    /// Each slot's state, shared by its servers.
    state: Vec<Rc<RefCell<u64>>>,
    /// The running servers, by label.
    running: HashMap<String, (Trigger, rt::JoinHandle<Result<(), Error>>)>,
}

impl Lanes {
    fn new() -> Self {
        Lanes {
            slots: Slot::group(2).collect(),
            seen: Seen::default(),
            state: vec![Rc::default(), Rc::default()],
            running: HashMap::new(),
        }
    }

    fn router(&self, slot: u32, port: &str) -> Router {
        let slot_ref = &self.slots[slot as usize];
        Server::builder()
            .slot(slot_ref)
            .route_by(HashPlacement::new(slot_ref.count()), shard_router)
            .fallback(Labeled {
                label: format!("{slot}/{port}"),
                seen: self.seen.clone(),
                shared: self.state[slot as usize].clone(),
            })
    }

    /// Serves slot `slot`'s server for `port` on `listener`.
    async fn serve(&mut self, slot: u32, port: &str, listener: Listener) {
        let stop = Trigger::default();
        let task = rt::spawn(
            self.router(slot, port)
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        // Let it start serving, and so claim its slot and lane.
        rt::sleep(Duration::from_millis(10)).await;
        self.running.insert(format!("{slot}/{port}"), (stop, task));
    }

    async fn stop(&mut self, label: &str) {
        let (stop, task) = self.running.remove(label).expect("running");
        stop.fire();
        task.await.unwrap().unwrap();
    }

    async fn stop_all(&mut self) {
        let labels: Vec<String> = self.running.keys().cloned().collect();
        for label in labels {
            self.stop(&label).await;
        }
    }

    fn seen(&self, label: &str) -> u32 {
        self.seen.borrow().get(label).copied().unwrap_or(0)
    }
}

/// A listener on `addr` (port 0: a new port) that shares its port.
async fn shared(addr: SocketAddr) -> Listener {
    Listener::bind(addr, ListenerOptions::new().reuse_port(true))
        .await
        .unwrap()
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// `CONNECT slot-<slot>` on a new connection to `addr`: the reply head and
/// the stream, or `None` once the server closed it.
pub(super) async fn steer(addr: SocketAddr, slot: u32) -> Option<(rt::TcpStream, Vec<u8>)> {
    let mut stream = rt::TcpStream::connect(addr).await.unwrap();
    let target = format!("slot-{slot}:{}", addr.port());
    let head = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut reply = Vec::new();
    let mut byte = [0u8; 1];
    while !reply.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte).await {
            Ok(1) => reply.push(byte[0]),
            _ => return None,
        }
    }
    Some((stream, reply))
}

/// HTTP/2 on a steered connection.
pub(super) async fn h2_on(stream: rt::TcpStream) -> h2::client::SendRequest<Bytes> {
    let (send, conn) = h2::client::handshake(stream).await.unwrap();
    rt::spawn(async move {
        let _ = conn.await;
    })
    .detach();
    send
}

/// A call for `key` on `send`: its status.
pub(super) async fn ask(send: &mut h2::client::SendRequest<Bytes>, key: Option<u64>) -> Status {
    let key = key.map(|key| key.to_string());
    let extra: Vec<(&str, &str)> = key.iter().map(|key| ("shard-id", key.as_str())).collect();
    call(send, request("/test.Any/Call", &extra), Bytes::new())
        .await
        .status()
}

/// A call for `key` on a connection to `port` steered to slot `at`: its
/// status.
pub(super) async fn ask_at(port: SocketAddr, at: u32, key: Option<u64>) -> Status {
    let (stream, reply) = steer(port, at).await.expect("steered");
    assert!(
        reply.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&reply)
    );
    let mut send = h2_on(stream).await;
    ask(&mut send, key).await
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

/// Two servers of slot 0 on two ports, and slot 1 on both ports too.
async fn two_by_two() -> (Lanes, SocketAddr, SocketAddr) {
    let mut lanes = Lanes::new();
    let a = shared(any()).await;
    let port_a = a.local_addr().unwrap();
    let b = shared(any()).await;
    let port_b = b.local_addr().unwrap();
    lanes.serve(0, "A", a).await;
    lanes.serve(0, "B", b).await;
    lanes.serve(1, "A", shared(port_a).await).await;
    lanes.serve(1, "B", shared(port_b).await).await;
    (lanes, port_a, port_b)
}

#[test]
fn two_servers_on_one_slot_on_different_ports_both_serve() {
    rt::test(|| async {
        let (mut lanes, port_a, port_b) = two_by_two().await;
        for (port, name) in [(port_a, "A"), (port_b, "B")] {
            for slot in 0..2 {
                let status = ask_at(port, slot, None).await;
                assert_eq!(status.code(), Code::Ok, "{status:?}");
                assert_eq!(status.message(), format!("{slot}/{name}"));
            }
        }
        lanes.stop_all().await;
    });
}

#[test]
fn a_second_server_on_the_same_slot_and_port_fails_with_config_error() {
    rt::test(|| async {
        let mut lanes = Lanes::new();
        let a = shared(any()).await;
        let port_a = a.local_addr().unwrap();
        lanes.serve(1, "A", a).await;
        let again = lanes
            .router(1, "A")
            .listener(shared(port_a).await)
            .serve_with_shutdown(std::future::ready(()))
            .await;
        assert_slot_taken(again, 1);
        // Another port on the same slot is fine.
        let b = shared(any()).await;
        lanes.serve(1, "B", b).await;
        assert_eq!(ask_at(port_a, 1, None).await.message(), "1/A");
        lanes.stop_all().await;
    });
}

#[test]
fn two_portless_servers_on_one_slot_fail_with_config_error() {
    rt::test(|| async {
        let mut lanes = Lanes::new();
        let (first, _) = Listener::in_process();
        lanes.serve(0, "P", first).await;
        let (second, _) = Listener::in_process();
        let again = lanes
            .router(0, "Q")
            .listener(second)
            .serve_with_shutdown(std::future::ready(()))
            .await;
        assert_slot_taken(again, 0);
        // A server on a port, beside the portless one, is fine.
        let a = shared(any()).await;
        let port_a = a.local_addr().unwrap();
        lanes.serve(0, "A", a).await;
        assert_eq!(ask_at(port_a, 0, None).await.message(), "0/A");
        lanes.stop_all().await;
    });
}

#[test]
fn hand_off_stays_on_its_port() {
    rt::test(|| async {
        let (mut lanes, port_a, port_b) = two_by_two().await;
        let placement = HashPlacement::new(2);
        let on_one = placement.key_on(1);
        // On slot 0, for slot 1's key: handed to slot 1 on the same port.
        let status = ask_at(port_a, 0, Some(on_one)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "1/A"));
        assert_eq!(lanes.seen("1/B"), 0, "never reached the other port");
        let status = ask_at(port_b, 0, Some(on_one)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "1/B"));
        assert_eq!(lanes.seen("1/A"), 1);
        lanes.stop_all().await;
    });
}

#[test]
fn steered_connection_stays_on_its_port() {
    rt::test(|| async {
        let (mut lanes, _port_a, port_b) = two_by_two().await;
        // Whichever slot accepts it, `CONNECT slot-1` on port B is served
        // by slot 1's port-B server.
        for _ in 0..8 {
            let status = ask_at(port_b, 1, None).await;
            assert_eq!(status.message(), "1/B");
        }
        assert_eq!(lanes.seen("1/A"), 0);
        lanes.stop_all().await;
    });
}

/// Slot 0 serves ports A and B, slot 1 only port A.
async fn missing_lane() -> (Lanes, SocketAddr, SocketAddr) {
    let mut lanes = Lanes::new();
    let a = shared(any()).await;
    let port_a = a.local_addr().unwrap();
    // Port B is slot 0's alone: nothing else listens there.
    let b = Listener::bind(any(), ListenerOptions::new()).await.unwrap();
    let port_b = b.local_addr().unwrap();
    lanes.serve(0, "A", a).await;
    lanes.serve(0, "B", b).await;
    lanes.serve(1, "A", shared(port_a).await).await;
    (lanes, port_a, port_b)
}

#[test]
fn hand_off_to_a_slot_without_the_lane_is_unavailable() {
    rt::test(|| async {
        let (mut lanes, port_a, port_b) = missing_lane().await;
        let on_one = HashPlacement::new(2).key_on(1);
        let status = ask_at(port_b, 0, Some(on_one)).await;
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert_eq!(lanes.seen("1/A"), 0, "not handed to another port's server");
        // Port A still hands off.
        assert_eq!(ask_at(port_a, 0, Some(on_one)).await.message(), "1/A");
        lanes.stop_all().await;
    });
}

#[test]
fn steered_socket_to_a_missing_lane_is_closed() {
    rt::test(|| async {
        let (mut lanes, _port_a, port_b) = missing_lane().await;
        // Slot 0 accepts it (it alone listens on port B), answers the
        // CONNECT, and hands the socket to slot 1, which has no port-B
        // server: the socket is closed with no HTTP/2 answer.
        let (mut stream, reply) = steer(port_b, 1).await.expect("answered");
        assert!(reply.starts_with(b"HTTP/1.1 200"));
        let mut buf = [0u8; 64];
        let read = rt::timeout(Duration::from_secs(10), stream.read(&mut buf))
            .await
            .expect("closed");
        assert!(
            matches!(read, Ok(0) | Err(_)),
            "closed unanswered: {read:?}"
        );
        assert_eq!(lanes.seen("1/A"), 0);
        lanes.stop_all().await;
    });
}

#[test]
fn inbox_lives_while_any_server_serves() {
    rt::test(|| async {
        let (mut lanes, _port_a, port_b) = two_by_two().await;
        let on_one = HashPlacement::new(2).key_on(1);
        lanes.stop("1/A").await;
        let status = ask_at(port_b, 0, Some(on_one)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "1/B"));
        lanes.stop("1/B").await;
        // Slot 1 has no server now: port B on slot 0 is alone, so steer to
        // slot 0 through a fresh connection there.
        let status = ask_at(port_b, 0, Some(on_one)).await;
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        lanes.stop_all().await;
    });
}

#[test]
fn shared_state_mutated_from_both_ports() {
    rt::test(|| async {
        let (mut lanes, port_a, port_b) = two_by_two().await;
        let on_one = HashPlacement::new(2).key_on(1);
        for port in [port_a, port_b] {
            let (stream, _) = steer(port, 0).await.expect("steered");
            let mut send = h2_on(stream).await;
            for _ in 0..50 {
                assert_eq!(ask(&mut send, Some(on_one)).await.code(), Code::Ok);
            }
        }
        assert_eq!(
            *lanes.state[1].borrow(),
            100,
            "both ports' calls, one state"
        );
        assert_eq!(*lanes.state[0].borrow(), 0);
        lanes.stop_all().await;
    });
}

/// One server per slot, each slot on its own port: hand-offs and steering
/// work across the ports, as before lanes.
#[test]
fn single_servers_on_different_ports_still_hand_off() {
    rt::test(|| async {
        let mut lanes = Lanes::new();
        let zero = Listener::bind(any(), ListenerOptions::new()).await.unwrap();
        let port_zero = zero.local_addr().unwrap();
        let one = Listener::bind(any(), ListenerOptions::new()).await.unwrap();
        lanes.serve(0, "X", zero).await;
        lanes.serve(1, "Y", one).await;
        let on_one = HashPlacement::new(2).key_on(1);
        let mut send = crate::common::connect(port_zero).await;
        let status = ask(&mut send, Some(on_one)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "1/Y"));
        assert_eq!(ask_at(port_zero, 1, None).await.message(), "1/Y");
        lanes.stop_all().await;
    });
}

/// Once a slot of the group has had several servers, the group is strict
/// per port even when servers stop: with slot 0 left with port A only and
/// slot 1 with port B only, a port-A call for slot 1's key ends
/// `Unavailable` instead of crossing to slot 1's port-B server.
#[test]
fn a_group_with_several_ports_stays_strict_after_servers_stop() {
    rt::test(|| async {
        let (mut lanes, port_a, _port_b) = two_by_two().await;
        lanes.stop("0/B").await;
        lanes.stop("1/A").await;
        let on_one = HashPlacement::new(2).key_on(1);
        let status = ask_at(port_a, 0, Some(on_one)).await;
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert_eq!(lanes.seen("1/B"), 0);
        lanes.stop_all().await;
    });
}
