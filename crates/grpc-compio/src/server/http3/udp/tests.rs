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
