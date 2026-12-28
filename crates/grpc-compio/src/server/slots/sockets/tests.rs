//! Port 0 for servers on every slot (#195): every slot binds one port no other
//! socket held, and a port lost before every slot bound it is tried again
//! with another. The lost port is made deterministic here: the probe hands
//! out a port a plain listener holds, as another process would.

use std::cell::Cell;
use std::collections::HashSet;

use super::*;

const ANY: &str = "127.0.0.1:0";

/// A server's settings by default: dual stack, the system's backlog.
const DEFAULTS: ListenSettings = ListenSettings {
    backlog: None,
    only_v6: false,
};

/// A server on `addr` over TCP alone, with the default settings.
fn tcp(addr: SocketAddr) -> Shape {
    Shape {
        addr,
        tcp: true,
        udp: false,
        settings: DEFAULTS,
    }
}

/// A server on `addr` over HTTP/3 alone.
#[cfg(feature = "http3")]
fn udp(addr: SocketAddr) -> Shape {
    Shape {
        tcp: false,
        udp: true,
        ..tcp(addr)
    }
}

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
    let sockets =
        reuse_port_sockets_probing(ANY.parse().unwrap(), 3, DEFAULTS, &mut probe).unwrap();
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
    let error =
        reuse_port_sockets_probing(ANY.parse().unwrap(), 2, DEFAULTS, &mut probe).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(calls.get(), PORT_TRIES);
}

#[test]
fn a_probe_that_fails_is_the_error() {
    let mut probe = || Err(io::Error::other("no port"));
    let error =
        reuse_port_sockets_probing(ANY.parse().unwrap(), 2, DEFAULTS, &mut probe).unwrap_err();
    assert_eq!(error.to_string(), "no port");
}

/// The kernel's own pick for a reuseport socket can be a port another
/// reuseport group holds; the probed port never is.
#[cfg(unix)]
#[test]
fn port_0_never_joins_another_reuseport_group() {
    let any: SocketAddr = ANY.parse().unwrap();
    let held: Vec<_> = (0..200)
        .map(|_| reuse_port_socket(any, DEFAULTS).unwrap())
        .collect();
    let held_ports: HashSet<u16> = held
        .iter()
        .map(|socket| socket.local_addr().unwrap().port())
        .collect();
    let mut servers = Vec::new();
    for _ in 0..100 {
        let sockets = reuse_port_sockets(any, 2, DEFAULTS).unwrap();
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
        .map(|_| crate::transport::http3::reuseport::bind(any, 1, false).unwrap())
        .collect();
    let held_ports: std::collections::HashSet<u16> = held
        .iter()
        .map(|group| group[0].local_addr().unwrap().port())
        .collect();
    let mut listeners = Vec::new();
    for _ in 0..300 {
        let listener = first_socket_with_http3(any, DEFAULTS).unwrap();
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
        match first_socket_with_http3(addr, DEFAULTS) {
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
    let sockets = reuse_port_sockets("[::]:0".parse().unwrap(), 2, DEFAULTS).unwrap();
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
    let alone = reuse_port_sockets("[::]:0".parse().unwrap(), 1, DEFAULTS).unwrap();
    accepts_ipv4(&alone[0]);
}

/// A port asked for that another listener holds with `SO_REUSEPORT`: the
/// slots' sockets would join its group, so the probe fails first.
#[cfg(unix)]
#[test]
fn a_port_another_group_listens_on_is_held() {
    let other = reuse_port_socket(ANY.parse().unwrap(), DEFAULTS).unwrap();
    let addr = other.local_addr().unwrap();
    // What the probe stops: the slots' socket joins without an error.
    drop(reuse_port_socket(addr, DEFAULTS).unwrap());
    let error = check_unheld(tcp(addr)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert!(error.to_string().contains("TCP port"), "{error}");
}

/// A free port passes, and so do the sockets the slots may share a port
/// with: an earlier server's connections in TIME_WAIT, and on Linux a
/// socket bound with `SO_REUSEADDR` that doesn't listen.
#[cfg(unix)]
#[test]
fn what_a_port_asked_for_may_have() {
    use std::io::Read;

    let addr = SocketAddr::new(
        std::net::Ipv4Addr::LOCALHOST.into(),
        free_tcp_port(ANY.parse().unwrap()).unwrap(),
    );
    check_unheld(tcp(addr)).unwrap();

    // The server closes first, so its side of the connection waits.
    let earlier = reuse_port_socket(addr, DEFAULTS).unwrap();
    earlier.set_nonblocking(false).unwrap();
    let mut client = std::net::TcpStream::connect(addr).unwrap();
    drop(earlier.accept().unwrap());
    drop(earlier);
    let mut rest = Vec::new();
    client.read_to_end(&mut rest).unwrap();
    drop(client);
    check_unheld(tcp(addr)).unwrap();

    // Linux lets sockets with SO_REUSEADDR share a port while none listens
    // (the test suites hold ports so); BSDs don't.
    #[cfg(target_os = "linux")]
    {
        let bound =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        bound.set_reuse_address(true).unwrap();
        bound.set_reuse_port(true).unwrap();
        bound.bind(&addr.into()).unwrap();
        check_unheld(tcp(addr)).unwrap();
    }
}

/// Errors other than a port in use come back as they are.
#[test]
fn other_bind_errors_are_kept() {
    // TEST-NET-1: no interface of this machine has it.
    let error = check_unheld(tcp("192.0.2.1:4000".parse().unwrap())).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrNotAvailable, "{error}");
    assert!(!error.to_string().contains("SO_REUSEPORT"), "{error}");
}

/// HTTP/3's UDP twin: a UDP reuseport group on the port would take the
/// slots' UDP sockets in.
#[cfg(all(unix, feature = "http3"))]
#[test]
fn a_udp_port_another_group_holds_is_held() {
    let other = crate::transport::http3::reuseport::bind(ANY.parse().unwrap(), 1, false).unwrap();
    let addr = other[0].local_addr().unwrap();
    let error = check_unheld(udp(addr)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert!(error.to_string().contains("UDP port"), "{error}");
    drop(other);
    check_unheld(udp(addr)).unwrap();
}

/// Closes `holder` from another thread after `after`, as the kernel closes
/// a killed process's sockets a moment after its death.
fn close_later<T: Send + 'static>(holder: T, after: Duration) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        std::thread::sleep(after);
        drop(holder);
    })
}

/// A port held for a moment longer, by another group's listener or UDP
/// sockets: the start waits for it.
#[cfg(unix)]
#[test]
fn a_port_that_comes_free_soon_is_waited_for() {
    crate::rt::test(|| async {
        let other = reuse_port_socket(ANY.parse().unwrap(), DEFAULTS).unwrap();
        let addr = other.local_addr().unwrap();
        check_unheld(tcp(addr)).unwrap_err();
        let closer = close_later(other, Duration::from_millis(100));
        wait_unheld(tcp(addr), Duration::from_secs(5))
            .await
            .expect("the port comes free");
        closer.join().unwrap();

        #[cfg(feature = "http3")]
        {
            let other =
                crate::transport::http3::reuseport::bind(ANY.parse().unwrap(), 1, false).unwrap();
            let addr = other[0].local_addr().unwrap();
            check_unheld(udp(addr)).unwrap_err();
            let closer = close_later(other, Duration::from_millis(100));
            wait_unheld(udp(addr), Duration::from_secs(5))
                .await
                .expect("the UDP port comes free");
            closer.join().unwrap();
        }
    });
}

/// A port held for longer than the wait fails the start once it is over.
#[cfg(unix)]
#[test]
fn a_port_held_past_the_wait_fails() {
    crate::rt::test(|| async {
        let other = reuse_port_socket(ANY.parse().unwrap(), DEFAULTS).unwrap();
        let addr = other.local_addr().unwrap();
        let start = crate::rt::now();
        let error = wait_unheld(tcp(addr), Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(
            crate::rt::now() - start >= Duration::from_millis(50),
            "it waited"
        );
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        assert!(error.to_string().contains("TCP port"), "{error}");
        // Not one that is free, or an error that waiting won't clear.
        drop(other);
        wait_unheld(tcp(addr), Duration::ZERO).await.unwrap();
        let elsewhere = "192.0.2.1:4000".parse().unwrap();
        let error = wait_unheld(tcp(elsewhere), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrNotAvailable, "{error}");
    });
}
/// Every slot's socket takes the server's settings: IPv6 alone, and the
/// backlog (Linux queues one connection more than it).
#[test]
fn every_slot_takes_the_servers_settings() {
    use crate::server::listen_defaults::tests::connect_until_one_waits;
    use crate::server::listen_defaults::tests::no_ipv6;

    let settings = ListenSettings {
        backlog: Some(1),
        only_v6: true,
    };
    if !no_ipv6() {
        let sockets = reuse_port_sockets("[::]:0".parse().unwrap(), 2, settings).unwrap();
        for socket in &sockets {
            assert!(socket2::SockRef::from(socket).only_v6().unwrap());
        }
        let port = sockets[0].local_addr().unwrap().port();
        let refused = std::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port));
        assert_eq!(
            refused.unwrap_err().kind(),
            io::ErrorKind::ConnectionRefused
        );
    }
    if cfg!(target_os = "linux") {
        let alone = reuse_port_sockets(ANY.parse().unwrap(), 1, settings).unwrap();
        let port = alone[0].local_addr().unwrap().port();
        assert_eq!(connect_until_one_waits(port, 8), 2);
    }
}

/// A probe takes the IP versions the server does: `[::]` on IPv6 alone
/// doesn't clash with an IPv4 socket on the port, as the slots wouldn't;
/// on both, it does on Linux. (macOS lets an IPv4 socket and one on both
/// have the port, and gives the first the IPv4 clients.)
#[test]
fn the_probe_takes_the_servers_ip_versions() {
    use crate::server::listen_defaults::tests::no_ipv6;

    if no_ipv6() {
        return;
    }
    let ipv4 = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
    let port = ipv4.local_addr().unwrap().port();
    let mut shape = tcp(SocketAddr::new(
        std::net::Ipv6Addr::UNSPECIFIED.into(),
        port,
    ));
    if cfg!(target_os = "linux") {
        let error = check_unheld(shape).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    }
    shape.settings.only_v6 = true;
    check_unheld(shape).unwrap();
}
