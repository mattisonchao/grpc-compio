use super::*;

/// Runs a classic BPF program over a UDP payload the way the kernel's
/// reuseport hook does, for the instructions [`PROGRAM`] uses. A load past
/// the end makes classic BPF return 0.
fn run(program: &[Insn], payload: &[u8]) -> u32 {
    let mut a: u32 = 0;
    let mut pc = 0;
    loop {
        let insn = program.get(pc).expect("the program ends in a return");
        pc += 1;
        let k = insn.k as usize;
        match insn.code {
            c if c == BPF_LD | BPF_W | BPF_LEN => a = payload.len() as u32,
            c if c == BPF_LD | BPF_B | BPF_ABS => match payload.get(k) {
                Some(&byte) => a = u32::from(byte),
                None => return 0,
            },
            c if c == BPF_LD | BPF_H | BPF_ABS => match payload.get(k..k + 2) {
                Some(&[high, low]) => a = u32::from(u16::from_be_bytes([high, low])),
                _ => return 0,
            },
            c if c & 0x07 == BPF_JMP => {
                let taken = match c & 0xf0 {
                    op if op == BPF_JEQ => a == insn.k,
                    op if op == BPF_JGE => a >= insn.k,
                    op if op == BPF_JSET => a & insn.k != 0,
                    op => panic!("a jump the interpreter doesn't know: {op:#x}"),
                };
                pc += usize::from(if taken { insn.jt } else { insn.jf });
            }
            c if c == BPF_RET | BPF_A => return a,
            c if c == BPF_RET | BPF_K => return insn.k,
            c => panic!("an instruction the interpreter doesn't know: {c:#x}"),
        }
    }
}

/// A small deterministic generator, so the test needs no dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn byte(&mut self) -> u8 {
        self.next() as u8
    }
}

fn short(dcid: &[u8], rest: usize) -> Vec<u8> {
    let mut datagram = vec![0x41];
    datagram.extend_from_slice(dcid);
    datagram.resize(datagram.len() + rest, 0x5a);
    datagram
}

fn long(dcid: &[u8], rest: usize) -> Vec<u8> {
    let mut datagram = vec![0xc3, 0, 0, 0, 1, dcid.len() as u8];
    datagram.extend_from_slice(dcid);
    datagram.resize(datagram.len() + rest, 0x5a);
    datagram
}

#[test]
fn every_jump_lands_inside_the_program() {
    for (at, insn) in PROGRAM.iter().enumerate() {
        if insn.code & 0x07 == BPF_JMP {
            for offset in [insn.jt, insn.jf] {
                assert!(
                    at + 1 + usize::from(offset) < PROGRAM.len(),
                    "instruction {at} jumps past the end"
                );
            }
        }
    }
    let last = PROGRAM.last().expect("a program");
    assert_eq!(last.code & 0x07, BPF_RET, "the program ends in a return");
}

#[test]
fn the_program_names_the_slot_in_our_ids() {
    for slot in [0, 1, 3, 63, 64, 1000, u16::MAX] {
        let id = cid::encode(slot, [1, 2, 3, 4, 5]);
        assert_eq!(run(&PROGRAM, &short(&id, 20)), u32::from(slot));
        assert_eq!(run(&PROGRAM, &long(&id, 1200)), u32::from(slot));
        // Nothing after the ID is needed.
        assert_eq!(run(&PROGRAM, &short(&id, 0)), u32::from(slot));
        assert_eq!(run(&PROGRAM, &long(&id, 0)), u32::from(slot));
    }
}

#[test]
fn the_program_hashes_everything_else() {
    let ours = cid::encode(2, [0; 5]);
    let cases: Vec<Vec<u8>> = vec![
        vec![],
        vec![0x40],
        short(&ours, 0)[..8].to_vec(),
        long(&ours, 0)[..13].to_vec(),
        short(&[0x13; 8], 20),
        long(&[0x13; 8], 1200),
        long(&[0x47; 12], 1200),
        long(&[0x47; 4], 1200),
        long(&[], 1200),
    ];
    for payload in cases {
        assert_eq!(run(&PROGRAM, &payload), cid::NO_SLOT, "{payload:02x?}");
    }
}

/// The program and the model agree on every datagram, ours or not.
#[test]
fn the_program_matches_the_model() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for round in 0..200_000 {
        let len = (rng.next() % 64) as usize;
        let mut payload: Vec<u8> = (0..len).map(|_| rng.byte()).collect();
        // Bias towards our layout, so both branches see matches.
        match round % 4 {
            0 if len > 1 => payload[1] = cid::FIRST_BYTE,
            1 if len > 6 => {
                payload[0] |= 0x80;
                payload[5] = cid::CID_LEN as u8;
                payload[6] = cid::FIRST_BYTE;
            }
            2 if len > 0 => payload[0] &= 0x7f,
            _ => {}
        }
        assert_eq!(
            run(&PROGRAM, &payload),
            cid::select(&payload),
            "{payload:02x?}"
        );
    }
}

#[test]
fn bind_gives_every_slot_a_socket_on_one_port() {
    let sockets = bind("127.0.0.1:0".parse().unwrap(), 4, false).unwrap();
    assert_eq!(sockets.len(), 4);
    let port = sockets[0].local_addr().unwrap().port();
    assert_ne!(port, 0);
    for socket in &sockets {
        assert_eq!(socket.local_addr().unwrap().port(), port);
    }
}

/// On Linux, the kernel runs the program: each datagram reaches the socket
/// of the slot its ID names, whatever port it comes from, and a datagram
/// that names no slot (or a slot past the group) still arrives somewhere.
#[cfg(target_os = "linux")]
#[test]
fn the_kernel_steers_by_connection_id() {
    use std::time::Duration;

    const SLOTS: u16 = 4;
    let sockets = bind("127.0.0.1:0".parse().unwrap(), usize::from(SLOTS), false).unwrap();
    assert!(
        steer(&sockets[0]),
        "classic BPF attaches without privileges"
    );
    let to = sockets[0].local_addr().unwrap();
    for socket in &sockets {
        socket
            .set_read_timeout(Some(Duration::from_millis(20)))
            .unwrap();
    }
    // Which socket got one datagram; drains them all.
    let arrived_at = |sockets: &[UdpSocket]| {
        let mut buf = [0u8; 2048];
        let mut at = Vec::new();
        for _ in 0..50 {
            for (i, socket) in sockets.iter().enumerate() {
                if socket.recv_from(&mut buf).is_ok() {
                    at.push(i);
                }
            }
            if !at.is_empty() {
                break;
            }
        }
        at
    };
    for sender in 0..16 {
        // A new source port each time, as after a NAT rebinding.
        let from = UdpSocket::bind("127.0.0.1:0").unwrap();
        for slot in 0..SLOTS {
            let id = cid::encode(slot, [sender as u8; 5]);
            from.send_to(&short(&id, 30), to).unwrap();
            assert_eq!(arrived_at(&sockets), [usize::from(slot)], "short header");
            from.send_to(&long(&id, 1200), to).unwrap();
            assert_eq!(arrived_at(&sockets), [usize::from(slot)], "long header");
        }
        for payload in [
            short(&cid::encode(SLOTS, [0; 5]), 30),
            short(&[0x13; 8], 30),
            long(&[0x13; 12], 1200),
            vec![0x40],
        ] {
            from.send_to(&payload, to).unwrap();
            assert_eq!(arrived_at(&sockets).len(), 1, "never dropped");
        }
    }
}

/// Port-0 groups bound while others are open each get a port of their own.
/// For UDP, Linux gives a port-0 bind with `SO_REUSEPORT` a port another
/// such socket holds, after a few hundred binds; a group that joined
/// another would split its datagrams with it.
#[cfg(unix)]
#[test]
fn port_zero_groups_never_share_a_port() {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut ports = std::collections::HashSet::new();
    let mut groups = Vec::new();
    for _ in 0..1000 {
        let group = bind(any, 2, false).unwrap();
        let port = group[0].local_addr().unwrap().port();
        assert_eq!(group[1].local_addr().unwrap().port(), port);
        assert!(ports.insert(port), "port {port} shared with another group");
        groups.push(group);
    }
}

/// A port a plain socket (no `SO_REUSEPORT`) holds, as another bind that
/// took a probed port would: a group can't bind it.
#[cfg(unix)]
fn held_port() -> (UdpSocket, u16) {
    let holder = UdpSocket::bind("127.0.0.1:0").unwrap();
    let port = holder.local_addr().unwrap().port();
    (holder, port)
}

/// A port-0 group whose probed port another bind took probes again, and
/// binds on the next port.
#[cfg(unix)]
#[test]
fn a_port_zero_group_probes_again_when_its_port_is_taken() {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (_holder, taken) = held_port();
    let mut probes = 0;
    let group = bind_unshared(any, 2, false, || {
        probes += 1;
        if probes == 1 {
            Ok(taken)
        } else {
            unshared_port(any)
        }
    })
    .unwrap();
    assert_eq!(probes, 2);
    let port = group[0].local_addr().unwrap().port();
    assert_ne!(port, taken);
    assert_eq!(group[1].local_addr().unwrap().port(), port);
}

/// It gives up after `PORT_ZERO_ATTEMPTS` taken ports, with `AddrInUse`.
#[cfg(unix)]
#[test]
fn a_port_zero_group_gives_up_after_its_attempts() {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (_holder, taken) = held_port();
    let mut probes = 0;
    let error = bind_unshared(any, 2, false, || {
        probes += 1;
        Ok(taken)
    })
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(probes, PORT_ZERO_ATTEMPTS);
}

/// A probe that fails fails the bind at once; a port that was asked for
/// is never swapped for another.
#[cfg(unix)]
#[test]
fn only_a_taken_probed_port_is_tried_again() {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut probes = 0;
    let error = bind_unshared(any, 2, false, || {
        probes += 1;
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    })
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(probes, 1);

    let (_holder, taken) = held_port();
    let asked = SocketAddr::new(any.ip(), taken);
    assert_eq!(
        bind(asked, 2, false).unwrap_err().kind(),
        io::ErrorKind::AddrInUse
    );
}
/// The instruction builders give the `struct sock_filter` fields as
/// written.
#[test]
fn instructions_are_built_field_by_field() {
    assert_eq!(
        stmt(BPF_RET | BPF_K, 7),
        Insn {
            code: BPF_RET | BPF_K,
            jt: 0,
            jf: 0,
            k: 7
        }
    );
    assert_eq!(
        jump(BPF_JMP | BPF_JEQ | BPF_K, 9, 1, 2),
        Insn {
            code: BPF_JMP | BPF_JEQ | BPF_K,
            jt: 1,
            jf: 2,
            k: 9
        }
    );
}

/// A socket in no reuseport group can't take the program: steering is
/// off, with an event saying so, and the socket still works.
#[cfg(target_os = "linux")]
#[test]
fn a_socket_outside_a_group_is_not_steered() {
    let alone = UdpSocket::bind("127.0.0.1:0").unwrap();
    let (steered, events) = crate::transport::transport_tests::capture(|| steer(&alone));
    assert!(!steered);
    assert!(
        crate::transport::transport_tests::logged(
            &events,
            &["connection-ID steering is off", "127.0.0.1"]
        ),
        "{events:?}"
    );
    assert!(attach(&alone).is_err());
}

/// An IPv6 group binds as `UdpSocket::bind` would, its sockets on one
/// port. Hosts without IPv6 can't bind it at all.
#[test]
fn an_ipv6_group_shares_one_port() {
    let Ok(group) = bind("[::1]:0".parse().unwrap(), 2, false) else {
        return;
    };
    let port = group[0].local_addr().unwrap().port();
    assert_eq!(group[1].local_addr().unwrap().port(), port);
    assert!(group[0].local_addr().unwrap().is_ipv6());
}

/// On `[::]`, a group takes both IP versions, as the TCP listeners do, or
/// IPv6 alone when the server says so.
#[test]
fn an_ipv6_group_takes_the_servers_ip_versions() {
    for only_v6 in [false, true] {
        let Ok(group) = bind("[::]:0".parse().unwrap(), 2, only_v6) else {
            return;
        };
        for socket in &group {
            let only = socket2::SockRef::from(socket).only_v6().unwrap();
            assert_eq!(only, only_v6);
        }
    }
}
