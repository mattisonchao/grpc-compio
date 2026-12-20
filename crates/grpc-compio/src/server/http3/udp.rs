//! Readying a UDP socket before compio-quic takes it.
//!
//! compio-quic reads control messages (ECN and the local address) with every
//! datagram and turns them on when it builds the endpoint. compio-io's
//! control-message iterator panics ("buffer too short") on a datagram that
//! carries none. On Linux the kernel builds control messages when a datagram
//! is read, so every datagram gets them once the options are on. On macOS
//! and FreeBSD the kernel builds them when a datagram arrives: one that was
//! queued before the options went on carries none, and the core that reads
//! it panics. That happens when a client sends before the endpoint exists,
//! for example when a server restarts on a fixed port that clients retry.
//!
//! So before handing the socket over, turn on a control message that comes
//! with every datagram, then drop what was queued. QUIC peers resend.

use std::io;
use std::net::{SocketAddr, UdpSocket};

/// The most queued datagrams to drop. A receive buffer holds far fewer; the
/// cap keeps a flood from holding the endpoint back.
const MAX_DROPPED: usize = 1 << 16;

/// Turns on a control message for every datagram on the non-blocking
/// `socket`, then drops the datagrams queued before that. Returns how many it
/// dropped.
pub(super) fn prime(socket: &UdpSocket) -> io::Result<usize> {
    let options = socket2::SockRef::from(socket);
    match socket.local_addr()? {
        SocketAddr::V4(_) => options.set_recv_tos_v4(true)?,
        SocketAddr::V6(_) => {
            options.set_recv_tclass_v6(true)?;
            if !options.only_v6()? {
                // compio-quic tries the same, and also goes on if the
                // platform refuses it on an IPv6 socket.
                let _ = options.set_recv_tos_v4(true);
            }
        }
    }
    Ok(drain(socket))
}

/// Reads and drops datagrams from the non-blocking `socket` until none are
/// left, or [`MAX_DROPPED`]. Returns how many it dropped.
fn drain(socket: &UdpSocket) -> usize {
    let mut byte = [0u8; 1];
    let mut dropped = 0;
    while dropped < MAX_DROPPED {
        match socket.recv_from(&mut byte) {
            Ok(_) => dropped += 1,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            // Empty, or an error the endpoint will see too.
            Err(_) => break,
        }
    }
    dropped
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queued(socket: &UdpSocket, n: usize) {
        let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
        for i in 0..n {
            sender
                .send_to(&[i as u8; 100], socket.local_addr().unwrap())
                .unwrap();
        }
    }

    #[test]
    fn prime_drops_what_was_queued() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        queued(&socket, 3);
        // Linux queues loopback datagrams on send, macOS a moment later:
        // wait until the first has arrived, then give the rest time.
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut buf = [0u8; 16];
        socket.peek_from(&mut buf).expect("a queued datagram");
        std::thread::sleep(std::time::Duration::from_millis(100));
        socket.set_nonblocking(true).unwrap();
        let dropped = prime(&socket).unwrap();
        assert!((1..=3).contains(&dropped), "dropped {dropped}");
        // Any that arrived after the drain arrive with control messages on;
        // read them so the count adds up.
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_millis(200)))
            .unwrap();
        let mut late = 0;
        while socket.recv_from(&mut buf).is_ok() {
            late += 1;
        }
        assert_eq!(dropped + late, 3, "every datagram is accounted for");
        assert!(socket2::SockRef::from(&socket).recv_tos_v4().unwrap());
    }

    /// A dual-stack IPv6 socket gets the IPv6 control message, and the
    /// IPv4 one where the system allows it. Hosts without IPv6 skip it.
    #[test]
    fn prime_on_a_dual_stack_socket() {
        let Ok(socket) = UdpSocket::bind("[::]:0") else {
            return;
        };
        let options = socket2::SockRef::from(&socket);
        if options.only_v6().unwrap() {
            return;
        }
        socket.set_nonblocking(true).unwrap();
        assert_eq!(prime(&socket).unwrap(), 0);
        assert!(options.recv_tclass_v6().unwrap());
    }

    #[test]
    fn prime_on_an_empty_socket() {
        let socket = UdpSocket::bind("[::1]:0").or_else(|_| UdpSocket::bind("127.0.0.1:0"));
        let socket = socket.unwrap();
        socket.set_nonblocking(true).unwrap();
        assert_eq!(prime(&socket).unwrap(), 0);
    }
}
