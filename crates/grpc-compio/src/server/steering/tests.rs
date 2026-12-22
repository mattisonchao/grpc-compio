use tokio::io::AsyncReadExt;

use super::*;

/// An ordinary HTTP/2 (or TLS) connection costs one look, which copies
/// nothing: its bytes stay in the socket's buffer, and HTTP/2 reads
/// them as if they were never looked at.
#[test]
fn a_plain_connection_costs_one_look_and_no_copy() {
    rt::test(|| async {
        let any = "127.0.0.1:0".parse().expect("an address");
        let listener = rt::TcpListener::bind(any).await.expect("bound");
        let addr = listener.local_addr().expect("an address");
        for first in [
            &b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"[..],
            b"\x16\x03\x01\x00\x05hello",
        ] {
            let mut client = rt::TcpStream::connect(addr).await.expect("connected");
            client.write_all(first).await.expect("written");
            client.flush().await.expect("flushed");
            let (mut server, _) = listener.accept().await.expect("accepted");
            let mut looks = 0;
            let decision = decide(&mut server, &mut looks).await.expect("decided");
            assert_eq!(looks, 1);
            let nothing = Bytes::new();
            assert_eq!(decision, Decision::Plain { bytes: nothing });
            let mut read = vec![0; first.len()];
            server.read_exact(&mut read).await.expect("read");
            assert_eq!(read, first);
        }
    });
}

/// A client that closes before sending anything is not served.
#[test]
fn a_connection_closed_before_its_first_byte_is_gone() {
    rt::test(|| async {
        let any = "127.0.0.1:0".parse().expect("an address");
        let listener = rt::TcpListener::bind(any).await.expect("bound");
        let addr = listener.local_addr().expect("an address");
        let client = rt::TcpStream::connect(addr).await.expect("connected");
        let (server, _) = listener.accept().await.expect("accepted");
        drop(client);
        let slot = Slot::group(2).next().expect("a slot");
        let shutdown = super::super::shutdown::Shutdown::default();
        let steered = steer(server, &slot, Lane::Portless, &shutdown.watch()).await;
        assert!(matches!(steered, Steered::Gone));
    });
}

/// A server that stops taking steered connections unregisters only its
/// own receiver, not one registered after it.
#[test]
fn a_replaced_receiver_stays_registered() {
    let slot = Slot::group(1).next().expect("a slot");
    let key = (slot.slot_group().id(), slot.id());
    let lane = Lane::Port(1);
    let registered = || RECEIVERS.with(|r| r.pick(key, lane, false, "a test").is_some());
    let first = serve(&slot, lane, |_| {});
    let second = serve(&slot, lane, |_| {});
    drop(first);
    assert!(registered(), "the second still takes connections");
    drop(second);
    assert!(!registered());
}

/// A connection steered to a slot no server serves is closed.
#[cfg(not(compio_sim))]
#[test]
fn a_connection_steered_to_an_unserved_slot_is_closed() {
    use std::io::Read;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bound");
    let mut client = std::net::TcpStream::connect(listener.local_addr().expect("an address"))
        .expect("connected");
    let (socket, _) = listener.accept().expect("accepted");
    let slot = Slot::group(2).nth(1).expect("a slot");
    let moving = Moving {
        socket,
        rest: Bytes::new(),
        tx_zerocopy: None,
        lane: Lane::Portless,
        alone: true,
    };
    arrive(slot.slot_group().id(), slot.id(), moving);
    let mut buf = [0; 1];
    assert_eq!(client.read(&mut buf).expect("closed"), 0);
}
