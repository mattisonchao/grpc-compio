//! Several servers on each slot, one per port. A call handed between slots,
//! or a connection steered with `CONNECT slot-K`, stays on the port it
//! arrived on. The helpers here dial and steer for other tests too.

use std::cell::Cell;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::BoxError;
use grpc_compio::server::{
    Call, Listener, ListenerOptions, Mailbox, NamedService, Router, Server, Service, SlotContext,
    Slots, SlotsHandle,
};
use grpc_compio::{Code, Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::slots::{any, expect_config, free_addr, labeled};
use crate::common::placements::{HashPlacement, shard_router};
use crate::common::{call, on_own_ports, request, stop_slots};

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

/// Slots 0 and 1 with servers A and B; slot 1's B is done already, as its
/// stream of connections has ended. The slots, and slot 0's port of each.
async fn without_b_on_slot_1() -> (SlotsHandle, SocketAddr, SocketAddr) {
    let (sender, port_b) = std::sync::mpsc::channel();
    let handle = Slots::new("api", 2)
        .add_server(|slot| labeled(&slot, "A", any()))
        .add_server(move |slot| {
            let sender = sender.clone();
            async move {
                let listener = if slot.id().get() == 0 {
                    let listener = Listener::bind(any(), ListenerOptions::new()).await?;
                    sender.send(listener.local_addr()?)?;
                    listener
                } else {
                    let none = futures_util::stream::empty::<std::io::Result<rt::TcpStream>>();
                    Listener::from_incoming(none)
                };
                let router = Server::builder()
                    .route_by(HashPlacement::new(slot.count()), shard_router)
                    .add_service(Named::<0>(format!("{}/B", slot.id())));
                Ok::<Router, BoxError>(router.listener(listener))
            }
        })
        .serve();
    handle.ready().await.unwrap();
    // Slot 1's B ends as soon as it serves.
    rt::sleep(Duration::from_millis(20)).await;
    let port_a = handle.local_addrs()[0];
    (handle, port_a, port_b.recv().unwrap())
}

/// A call for a slot whose server on that port is done fails at once, and
/// never reaches the slot's server on another port, which goes on taking
/// its own hand-offs.
#[test]
fn a_hand_off_to_a_slot_without_the_port_is_unavailable() {
    rt::test(|| async {
        let (handle, port_a, port_b) = without_b_on_slot_1().await;
        let on_one = HashPlacement::new(2).key_on(1);
        // Port B is slot 0's alone.
        let mut send = crate::common::connect(port_b).await;
        let started = rt::now();
        let status = ask(&mut send, Some(on_one)).await;
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert!(rt::now() - started < Duration::from_millis(500), "at once");
        assert_eq!(ask_at(port_a, 0, Some(on_one)).await.message(), "1/A");
        stop_slots(handle).await;
    });
}

/// Slot 0 accepts it, answers the CONNECT, and hands the socket to slot 1,
/// which has no port-B server any more: the socket is closed with no HTTP/2
/// answer.
#[test]
fn a_connection_steered_to_a_slot_without_the_port_is_closed() {
    rt::test(|| async {
        let (handle, _port_a, port_b) = without_b_on_slot_1().await;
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
        stop_slots(handle).await;
    });
}

/// Each slot on a port of its own: hand-offs and steering work across them,
/// as it is one server to the slots.
#[test]
fn slots_on_ports_of_their_own_hand_off() {
    rt::test(|| async {
        let (handle, addrs) = on_own_ports(2, |slot| {
            Server::builder()
                .route_by(HashPlacement::new(slot.count()), shard_router)
                .fallback(Named::<0>(format!("{}/own", slot.id())))
        })
        .await;
        let on_one = HashPlacement::new(2).key_on(1);
        let mut send = crate::common::connect(addrs[0]).await;
        let status = ask(&mut send, Some(on_one)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "1/own"));
        assert_eq!(ask_at(addrs[0], 1, None).await.message(), "1/own");
        stop_slots(handle).await;
    });
}

/// The servers of a slot share its state through its mailbox value: no lock,
/// no message.
#[derive(Default)]
struct Calls(Cell<u64>);

impl Mailbox for Calls {
    type Message = std::convert::Infallible;

    async fn on_message(&self, _slot: &SlotContext<Self>, never: std::convert::Infallible) {
        match never {}
    }
}

/// Counts the calls of its slot, on whichever port.
struct Counting(SlotContext<Calls>);

impl Service for Counting {
    async fn call(&self, _call: Call) -> Status {
        let calls = &self.0.local().0;
        calls.set(calls.get() + 1);
        Status::ok(format!("{}: {}", self.0.id(), calls.get()))
    }
}

#[test]
fn a_slots_servers_share_its_state() {
    rt::test(|| async {
        let counting = |slot: SlotContext<Calls>| {
            Server::builder()
                .listen(any())
                .route_by(HashPlacement::new(slot.count()), shard_router)
                .fallback(Counting(slot))
        };
        let handle = Slots::new("api", 2)
            .mailbox(|_slot| Calls::default())
            .add_server(counting)
            .add_server(counting)
            .serve();
        handle.ready().await.unwrap();
        let on_one = HashPlacement::new(2).key_on(1);
        let mut last = Status::ok("");
        for port in handle.local_addrs() {
            for _ in 0..50 {
                last = ask_at(port, 0, Some(on_one)).await;
            }
        }
        assert_eq!(last.message(), "1: 100", "both ports' calls, one state");
        stop_slots(handle).await;
    });
}

/// Names a service, for the security-boundary test.
struct Named<const N: u8>(String);

impl NamedService for Named<0> {
    const NAME: &'static str = "test.Any";
}

impl NamedService for Named<1> {
    const NAME: &'static str = "test.Coord";
}

impl<const N: u8> Service for Named<N> {
    async fn call(&self, _call: Call) -> Status {
        Status::ok(self.0.clone())
    }
}

/// A call to the coordination service's path sent to the public port, for a
/// key another slot owns, is handed to that slot's public server, which has
/// no such service: it ends `Unimplemented`, never on the coordination
/// server. The same over a connection steered to the owner.
#[test]
fn a_hand_off_never_crosses_to_another_ports_services() {
    rt::test(|| async {
        let route = |slot: &SlotContext| {
            Server::builder()
                .listen(any())
                .route_by(HashPlacement::new(slot.count()), shard_router)
        };
        let handle = Slots::new("api", 2)
            .add_server(move |slot| route(&slot).add_service(Named::<0>("public".into())))
            .add_server(move |slot| route(&slot).add_service(Named::<1>("coord".into())))
            .serve();
        handle.ready().await.unwrap();
        let public = handle.local_addrs()[0];
        let key = HashPlacement::new(2).key_on(1).to_string();
        for at in [0, 1] {
            let (stream, _) = steer(public, at).await.expect("steered");
            let mut send = h2_on(stream).await;
            let request = request("/test.Coord/Do", &[("shard-id", key.as_str())]);
            let answer = call(&mut send, request, Bytes::new()).await;
            assert_eq!(answer.code(), Code::Unimplemented, "{:?}", answer.status());
        }
        stop_slots(handle).await;
    });
}

/// One port on two IPs is one port: refused before anything binds.
#[test]
fn one_port_on_two_ips_is_config_error() {
    rt::test(|| async {
        let port = free_addr().port();
        let handle = Slots::new("api", 2)
            .add_server(move |slot| labeled(&slot, "A", ([127, 0, 0, 1], port).into()))
            .add_server(move |slot| labeled(&slot, "B", ([0, 0, 0, 0], port).into()))
            .serve();
        expect_config(handle.await, "two servers listen on port");
    });
}
