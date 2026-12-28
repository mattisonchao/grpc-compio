use super::*;

#[test]
fn a_connection_is_steered_only_when_its_initial_named_this_slot() {
    let here = Some(SlotId::new(2));
    let to_two = cid::encode(2, [9; 5]);
    let to_three = cid::encode(3, [9; 5]);
    assert_eq!(steered_to(here, &to_two), here);
    assert_eq!(steered_to(here, &to_three), None, "steered elsewhere");
    assert_eq!(steered_to(here, &[0x13; 8]), None, "a generic client");
    assert_eq!(steered_to(None, &to_two), None, "no slot known");
}

/// A loopback TCP listener, and a UDP socket holding its port's UDP twin.
#[cfg(not(compio_sim))]
fn tcp_port_with_its_udp_twin_taken() -> (std::net::TcpListener, std::net::UdpSocket) {
    loop {
        let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        if let Ok(udp) = std::net::UdpSocket::bind(tcp.local_addr().unwrap()) {
            return (tcp, udp);
        }
    }
}

/// With port 0, TCP picks a port whose UDP twin a socket holds (here, the
/// first listener): h2 and HTTP/3 move together to another port TCP picks,
/// rather than failing to bind (#194).
#[cfg(not(compio_sim))]
#[test]
fn port_zero_moves_off_a_port_whose_udp_twin_is_taken() {
    rt::test(|| async {
        let (tcp, _held) = tcp_port_with_its_udp_twin_taken();
        let taken = tcp.local_addr().unwrap().port();
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let mut first = Some(tcp);
        let (listener, socket) = bind_twins(addr, Duration::ZERO, || {
            let first = first.take();
            async move {
                match first {
                    Some(tcp) => Listener::from_std(tcp),
                    None => Listener::bind(addr, ListenerOptions::new()).await,
                }
            }
        })
        .await
        .unwrap();
        let port = listener.local_addr().unwrap().port();
        assert_ne!(port, taken);
        assert_eq!(socket.local_addr().unwrap().port(), port);
    });
}

/// A port the application chose whose UDP twin stays taken fails to bind,
/// once the wait for it is over: it is that port or none.
#[cfg(not(compio_sim))]
#[test]
fn a_chosen_port_whose_udp_twin_is_taken_fails_to_bind() {
    rt::test(|| async {
        let (tcp, _held) = tcp_port_with_its_udp_twin_taken();
        let addr = tcp.local_addr().unwrap();
        drop(tcp);
        let listen = || Listener::bind(addr, ListenerOptions::new());
        let err = bind_twins(addr, Duration::from_millis(50), listen)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::Bind { source, .. } if source.kind() == std::io::ErrorKind::AddrInUse),
            "{err:?}"
        );
    });
}

/// A chosen port whose UDP twin a server killed a moment ago still holds
/// is waited for: the socket closes a little later, and both bind.
#[cfg(not(compio_sim))]
#[test]
fn a_chosen_port_whose_udp_twin_comes_free_is_bound() {
    rt::test(|| async {
        let (tcp, held) = tcp_port_with_its_udp_twin_taken();
        let addr = tcp.local_addr().unwrap();
        drop(tcp);
        let closer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            drop(held);
        });
        let (listener, socket) = bind_tcp_and_udp(addr, ListenerOptions::new)
            .await
            .expect("the UDP twin comes free");
        assert_eq!(listener.local_addr().unwrap(), addr);
        assert_eq!(socket.local_addr().unwrap(), addr);
        closer.join().unwrap();
    });
}
