//! Dual stack and the backlog (#267).

use std::io::Read;
use std::io::Write;
use std::net::Ipv4Addr;
use std::net::TcpStream;

use super::*;
use crate::server::Listener;
use crate::server::ListenerOptions;

/// No IPv6 here (some containers): the dual-stack tests are skipped.
pub(crate) fn no_ipv6() -> bool {
    let missing = std::net::TcpListener::bind("[::1]:0").is_err();
    if missing {
        eprintln!("no IPv6 loopback here: skipped");
    }
    missing
}

/// Connects to `port` on 127.0.0.1 and checks `listener` accepts it.
pub(crate) fn accepts_ipv4(listener: &std::net::TcpListener) {
    let port = listener.local_addr().unwrap().port();
    let mut client = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .unwrap_or_else(|error| panic!("IPv4 connect to [::]:{port}: {error}"));
    listener.set_nonblocking(false).unwrap();
    let (mut accepted, from) = listener.accept().unwrap();
    // A v4 client on a dual-stack socket: ::ffff:127.0.0.1.
    assert_eq!(from.ip().to_canonical(), Ipv4Addr::LOCALHOST);
    client.write_all(b"x").unwrap();
    client.flush().unwrap();
    let mut byte = [0u8; 1];
    accepted.read_exact(&mut byte).unwrap();
    assert_eq!(&byte, b"x");
}

#[test]
fn an_ipv6_socket_takes_ipv4_too() {
    if no_ipv6() {
        return;
    }
    let addr: SocketAddr = "[::]:0".parse().unwrap();
    let socket = socket2::Socket::new(
        socket2::Domain::IPV6,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    // As `net.ipv6.bindv6only=1` leaves it.
    socket.set_only_v6(true).unwrap();
    set_dual_stack(&socket, addr);
    assert!(!socket.only_v6().unwrap());
    socket.bind(&addr.into()).unwrap();
    socket.listen(backlog()).unwrap();
    accepts_ipv4(&socket.into());
}

#[test]
fn a_listener_on_the_ipv6_wildcard_takes_ipv4() {
    if no_ipv6() {
        return;
    }
    crate::rt::test(|| async {
        let any: SocketAddr = "[::]:0".parse().unwrap();
        let listener = Listener::bind(any, ListenerOptions::new()).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .unwrap_or_else(|error| panic!("IPv4 connect to [::]:{port}: {error}"));
    });
}

/// An application can still ask for IPv6 only.
#[test]
fn a_listener_configured_ipv6_only_refuses_ipv4() {
    if no_ipv6() {
        return;
    }
    crate::rt::test(|| async {
        let any: SocketAddr = "[::]:0".parse().unwrap();
        let options = ListenerOptions::new().configure(|socket| socket.set_only_v6(true));
        let listener = Listener::bind(any, options).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let error = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
    });
}

#[test]
fn an_ipv4_socket_is_left_alone() {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    set_dual_stack(&socket, addr);
    socket.bind(&addr.into()).unwrap();
}

#[test]
fn somaxconn_is_the_backlog() {
    assert_eq!(backlog_from_somaxconn(Some("4096\n")), 4096);
    assert_eq!(backlog_from_somaxconn(Some("65535")), 65535);
    assert_eq!(backlog_from_somaxconn(Some(" 200000 \n")), 200_000);
}

#[test]
fn a_somaxconn_too_big_for_an_int_is_capped() {
    assert_eq!(backlog_from_somaxconn(Some("4294967296\n")), i32::MAX);
}

#[test]
fn no_somaxconn_is_somaxconn_the_constant() {
    assert_eq!(backlog_from_somaxconn(None), SOMAXCONN);
    assert_eq!(backlog_from_somaxconn(Some("0\n")), SOMAXCONN);
    assert_eq!(backlog_from_somaxconn(Some("")), SOMAXCONN);
    assert_eq!(backlog_from_somaxconn(Some("-1\n")), SOMAXCONN);
    assert_eq!(backlog_from_somaxconn(Some("lots\n")), SOMAXCONN);
}

/// On Linux, the backlog is what the system says, not a constant.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn the_backlog_follows_the_system() {
    let contents = std::fs::read_to_string("/proc/sys/net/core/somaxconn").ok();
    assert_eq!(backlog(), backlog_from_somaxconn(contents.as_deref()));
    assert_eq!(backlog(), system_backlog());
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
#[test]
fn the_backlog_is_positive() {
    assert!(backlog() > 0, "backlog {}", backlog());
}
