//! Port 0 for servers on every slot (#195): every slot binds one port no other
//! socket held, and a port lost before every slot bound it is tried again
//! with another. The lost port is made deterministic here: the probe hands
//! out a port a plain listener holds, as another process would.

use std::cell::Cell;
use std::collections::HashSet;

use super::*;

const ANY: &str = "127.0.0.1:0";

/// A port another socket holds while the returned listener lives.
fn taken() -> (std::net::TcpListener, u16) {
    let listener = std::net::TcpListener::bind(ANY).unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

/// Hands out `ports` in turn, counting the calls.
fn probe_of(ports: Vec<u16>, calls: &Cell<usize>) -> impl FnMut() -> io::Result<u16> + '_ {
    let mut ports = ports.into_iter();
    move || {
        calls.set(calls.get() + 1);
        Ok(ports.next().expect("no more ports"))
    }
}

#[test]
fn the_slots_retry_a_port_another_socket_took() {
    let (_held, lost) = taken();
    let free = free_tcp_port(ANY.parse().unwrap()).unwrap();
    let calls = Cell::new(0);
    let mut probe = probe_of(vec![lost, free], &calls);
    let sockets = reuse_port_sockets_probing(ANY.parse().unwrap(), 3, &mut probe).unwrap();
    assert_eq!(calls.get(), 2);
    assert_eq!(sockets.len(), 3);
    for socket in &sockets {
        assert_eq!(socket.local_addr().unwrap().port(), free);
    }
}

#[test]
fn the_slots_give_up_after_their_tries() {
    let (_held, lost) = taken();
    let calls = Cell::new(0);
    let mut probe = probe_of(vec![lost; PORT_TRIES], &calls);
    let error = reuse_port_sockets_probing(ANY.parse().unwrap(), 2, &mut probe).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(calls.get(), PORT_TRIES);
}

#[test]
fn a_probe_that_fails_is_the_error() {
    let mut probe = || Err(io::Error::other("no port"));
    let error = reuse_port_sockets_probing(ANY.parse().unwrap(), 2, &mut probe).unwrap_err();
    assert_eq!(error.to_string(), "no port");
}

/// The kernel's own pick for a reuseport socket can be a port another
/// reuseport group holds; the probed port never is.
#[cfg(unix)]
#[test]
fn port_0_never_joins_another_reuseport_group() {
    let any: SocketAddr = ANY.parse().unwrap();
    let held: Vec<_> = (0..200).map(|_| reuse_port_socket(any).unwrap()).collect();
    let held_ports: HashSet<u16> = held
        .iter()
        .map(|socket| socket.local_addr().unwrap().port())
        .collect();
    let mut servers = Vec::new();
    for _ in 0..100 {
        let sockets = reuse_port_sockets(any, 2).unwrap();
        let port = sockets[0].local_addr().unwrap().port();
        assert!(!held_ports.contains(&port), "port {port} has another group");
        servers.push(sockets);
    }
}

/// With port 0, a server with HTTP/3 takes a port no UDP socket holds:
/// the kernel's TCP pick ignores UDP, and the UDP sockets would join a
/// reuseport group already on the port.
#[cfg(all(unix, feature = "http3"))]
#[test]
fn a_port_for_http3_is_free_for_udp() {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    // Other servers' UDP groups, on ports the kernel picked.
    let held: Vec<_> = (0..500)
        .map(|_| crate::transport::http3::reuseport::bind(any, 1).unwrap())
        .collect();
    let held_ports: std::collections::HashSet<u16> = held
        .iter()
        .map(|group| group[0].local_addr().unwrap().port())
        .collect();
    let mut listeners = Vec::new();
    for _ in 0..300 {
        let listener = first_socket_with_http3(any).unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(!held_ports.contains(&port), "port {port} has a UDP group");
        listeners.push(listener);
    }
}

#[cfg(feature = "http3")]
#[test]
fn a_port_asked_for_with_http3_is_kept() {
    // A port found free can be another test's before it is bound again:
    // then it is in use, and another is tried.
    for clashes in 0.. {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        match first_socket_with_http3(addr) {
            Ok(listener) => {
                assert_eq!(listener.local_addr().unwrap(), addr);
                return;
            }
            Err(error) if error.kind() == io::ErrorKind::AddrInUse && clashes < 100 => {}
            Err(error) => panic!("binding {addr}: {error}"),
        }
    }
}

/// A wildcard IPv6 address takes IPv4 clients on every slot's socket, whatever
/// `net.ipv6.bindv6only` says (#267).
#[test]
fn every_slot_on_the_ipv6_wildcard_takes_ipv4() {
    use crate::server::listen_defaults::tests::accepts_ipv4;
    use crate::server::listen_defaults::tests::no_ipv6;

    if no_ipv6() {
        return;
    }
    let sockets = reuse_port_sockets("[::]:0".parse().unwrap(), 2).unwrap();
    for socket in &sockets {
        assert!(!socket2::SockRef::from(socket).only_v6().unwrap());
    }
    // The kernel picks a socket of the group for each connection: a
    // refused one would fail here.
    let port = sockets[0].local_addr().unwrap().port();
    for _ in 0..8 {
        std::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port))
            .unwrap_or_else(|error| panic!("IPv4 connect to [::]:{port}: {error}"));
    }
    drop(sockets);
    let alone = reuse_port_sockets("[::]:0".parse().unwrap(), 1).unwrap();
    accepts_ipv4(&alone[0]);
}
