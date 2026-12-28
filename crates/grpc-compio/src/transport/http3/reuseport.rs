//! Per-slot UDP sockets on one port, with a classic BPF program that sends
//! each datagram to the slot its connection ID names.
//!
//! The sockets join one `SO_REUSEPORT` group in slot order, so a socket's
//! index in the group is its slot. The program
//! (`SO_ATTACH_REUSEPORT_CBPF`, Linux only, no privileges needed) reads the
//! destination connection ID and returns the slot in it as the index, the
//! choice [`cid::select`] models. For anything else it returns an index past
//! the group's end, and the kernel falls back to its 4-tuple hash: such
//! datagrams are never dropped, and a call that lands on the wrong slot is
//! handed to its owner.
//!
//! Elsewhere (other systems, or an attach error) the sockets still share the
//! port and the kernel hashes every datagram, as before.

use std::io;
use std::net::{SocketAddr, UdpSocket};

use super::cid;

/// One classic BPF instruction, as `struct sock_filter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Insn {
    pub(crate) code: u16,
    pub(crate) jt: u8,
    pub(crate) jf: u8,
    pub(crate) k: u32,
}

// Opcode parts, from linux/filter.h (and the BSD packet filter before it).
pub(crate) const BPF_LD: u16 = 0x00;
pub(crate) const BPF_JMP: u16 = 0x05;
pub(crate) const BPF_RET: u16 = 0x06;
pub(crate) const BPF_W: u16 = 0x00;
pub(crate) const BPF_H: u16 = 0x08;
pub(crate) const BPF_B: u16 = 0x10;
pub(crate) const BPF_ABS: u16 = 0x20;
pub(crate) const BPF_LEN: u16 = 0x80;
pub(crate) const BPF_JEQ: u16 = 0x10;
pub(crate) const BPF_JGE: u16 = 0x30;
pub(crate) const BPF_JSET: u16 = 0x40;
pub(crate) const BPF_K: u16 = 0x00;
pub(crate) const BPF_A: u16 = 0x10;

const fn stmt(code: u16, k: u32) -> Insn {
    Insn {
        code,
        jt: 0,
        jf: 0,
        k,
    }
}

const fn jump(code: u16, k: u32, jt: u8, jf: u8) -> Insn {
    Insn { code, jt, jf, k }
}

/// Where the short-header DCID's slot bytes start: after the first byte and
/// the CID's own first byte.
const SHORT_SLOT_AT: u32 = 2;
/// A short header needs its first byte and a whole CID.
const SHORT_MIN_LEN: u32 = 1 + cid::CID_LEN as u32;
/// Long header: first byte, version (4), DCID length (1), then the DCID.
const LONG_DCID_LEN_AT: u32 = 5;
const LONG_DCID_AT: u32 = LONG_DCID_LEN_AT + 1;
const LONG_MIN_LEN: u32 = LONG_DCID_AT + cid::CID_LEN as u32;

/// The program. The kernel runs it with the packet starting at the UDP
/// payload; it returns the socket index. Each length is checked before the
/// bytes are read, so a read never runs off the end (which would make
/// classic BPF return 0, slot 0).
pub(crate) const PROGRAM: [Insn; 17] = [
    // 0: A = payload length; too short for any header of ours → hash.
    stmt(BPF_LD | BPF_W | BPF_LEN, 0),
    jump(BPF_JMP | BPF_JGE | BPF_K, SHORT_MIN_LEN, 0, 14), // → 16
    // 2: the header form bit.
    stmt(BPF_LD | BPF_B | BPF_ABS, 0),
    jump(BPF_JMP | BPF_JSET | BPF_K, 0x80, 4, 0), // long → 8
    // 4: short header: the DCID starts at byte 1.
    stmt(BPF_LD | BPF_B | BPF_ABS, 1),
    jump(BPF_JMP | BPF_JEQ | BPF_K, cid::FIRST_BYTE as u32, 0, 10), // → 16
    stmt(BPF_LD | BPF_H | BPF_ABS, SHORT_SLOT_AT),
    stmt(BPF_RET | BPF_A, 0),
    // 8: long header: the DCID length byte, then the DCID.
    stmt(BPF_LD | BPF_W | BPF_LEN, 0),
    jump(BPF_JMP | BPF_JGE | BPF_K, LONG_MIN_LEN, 0, 6), // → 16
    stmt(BPF_LD | BPF_B | BPF_ABS, LONG_DCID_LEN_AT),
    jump(BPF_JMP | BPF_JEQ | BPF_K, cid::CID_LEN as u32, 0, 4), // → 16
    stmt(BPF_LD | BPF_B | BPF_ABS, LONG_DCID_AT),
    jump(BPF_JMP | BPF_JEQ | BPF_K, cid::FIRST_BYTE as u32, 0, 2), // → 16
    stmt(BPF_LD | BPF_H | BPF_ABS, LONG_DCID_AT + 1),
    stmt(BPF_RET | BPF_A, 0),
    // 16: not ours: past any group's end, so the kernel hashes.
    stmt(BPF_RET | BPF_K, cid::NO_SLOT),
];

/// Binds `slots` UDP sockets on `addr` in one `SO_REUSEPORT` group, in slot
/// order: socket `i` is index `i` in the group, so it serves slot `i`. With
/// port 0, all take a port no UDP socket holds ([`unshared_port`]), probing
/// again if another bind takes it first. On IPv6, they take both IP
/// versions, or IPv6 alone for `only_v6`.
pub(crate) fn bind(addr: SocketAddr, slots: usize, only_v6: bool) -> io::Result<Vec<UdpSocket>> {
    match addr.port() {
        0 => bind_unshared(addr, slots, only_v6, || unshared_port(addr)),
        _ => bind_group(addr, slots, only_v6),
    }
}

/// How many ports a port-0 group tries before it gives up.
pub(crate) const PORT_ZERO_ATTEMPTS: u32 = 8;

/// Binds a group of `slots` on the port `probe` finds. A port another bind
/// took after the probe fails the group with `AddrInUse`: then the group
/// closes and binds again on a new probe, up to [`PORT_ZERO_ATTEMPTS`]
/// times. Any other error, and the last `AddrInUse`, is returned.
fn bind_unshared(
    addr: SocketAddr,
    slots: usize,
    only_v6: bool,
    mut probe: impl FnMut() -> io::Result<u16>,
) -> io::Result<Vec<UdpSocket>> {
    let mut attempt = 1;
    loop {
        let port = probe()?;
        match bind_group(SocketAddr::new(addr.ip(), port), slots, only_v6) {
            Err(error)
                if error.kind() == io::ErrorKind::AddrInUse && attempt < PORT_ZERO_ATTEMPTS =>
            {
                tracing::debug!(
                    port,
                    attempt,
                    "another bind took the probed port; probing again" // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                );
                attempt += 1;
            }
            bound => return bound,
        }
    }
}

/// Binds `slots` sockets on `addr` in one group. On an error the sockets
/// bound so far close.
fn bind_group(addr: SocketAddr, slots: usize, only_v6: bool) -> io::Result<Vec<UdpSocket>> {
    let first = bind_one(addr, true, only_v6)?;
    let addr = first.local_addr()?;
    let mut sockets = Vec::with_capacity(slots.max(1));
    sockets.push(first);
    for _ in 1..slots {
        sockets.push(bind_one(addr, true, only_v6)?);
    }
    Ok(sockets)
}

/// A UDP port on `addr`'s IP that no socket holds, for a new reuseport
/// group. For UDP, Linux gives a port-0 bind with `SO_REUSEPORT` a port
/// that another such socket of the same user may hold, and the new socket
/// then joins that socket's group, splitting the datagrams between two
/// servers. A bind without the option can't get a held port.
///
/// The probe is closed before the group binds the port, and another bind
/// can take the port in between; nothing closes that window short of the
/// kernel. A plain bind that takes it makes the group's bind fail with
/// `AddrInUse`, and [`bind`] then probes again (at most
/// [`PORT_ZERO_ATTEMPTS`] times). A reuseport bind that takes it would
/// share it, but needs the kernel to pick this port for it in that moment.
pub(crate) fn unshared_port(addr: SocketAddr) -> io::Result<u16> {
    // Both IP versions: free for a group that takes IPv6 alone too.
    let probe = bind_one(SocketAddr::new(addr.ip(), 0), false, false)?;
    Ok(probe.local_addr()?.port())
}

/// Fails with `AddrInUse` if a UDP socket holds `addr`'s port: a bind
/// without `SO_REUSEPORT` can't share it, where a group would join a
/// reuseport group there. It takes the IP versions the group would
/// (`only_v6`), and is closed again.
pub(crate) fn check_unheld(addr: SocketAddr, only_v6: bool) -> io::Result<()> {
    bind_one(addr, false, only_v6).map(drop)
}

/// Attaches [`PROGRAM`] to the reuseport group of `socket` (any of them).
/// Every slot in the group must then issue connection IDs that name it.
/// Returns whether it's attached: never on other systems, and a failure
/// is logged once and leaves the sockets unsteered, not broken.
pub(crate) fn steer(socket: &UdpSocket) -> bool {
    match attach(socket) {
        Ok(attached) => attached,
        Err(error) => {
            tracing::info!(
                addr = ?socket.local_addr().ok(),
                %error,
                "HTTP/3 connection-ID steering is off: the reuseport program didn't attach; \
                 calls that land on another slot are handed to their owner"
            );
            false
        }
    }
}

fn bind_one(addr: SocketAddr, reuse_port: bool, only_v6: bool) -> io::Result<UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    #[cfg(unix)]
    if reuse_port {
        socket.set_reuse_port(true)?;
    }
    #[cfg(not(unix))]
    let _ = reuse_port;
    // As the TCP listeners: a `[::]` address also takes IPv4 where the
    // system allows it, unless the server takes IPv6 alone.
    crate::server::listen_defaults::set_ip_versions(&socket, addr, only_v6)?;
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

/// Attaches [`PROGRAM`] to `socket`'s reuseport group. `Ok(false)` where the
/// system has no such option.
#[cfg(target_os = "linux")]
// setsockopt with a pointer: neither std nor socket2 has this option.
#[allow(unsafe_code)]
fn attach(socket: &UdpSocket) -> io::Result<bool> {
    use std::os::fd::AsRawFd;

    let mut filters: Vec<libc::sock_filter> = PROGRAM
        .iter()
        .map(|insn| libc::sock_filter {
            code: insn.code,
            jt: insn.jt,
            jf: insn.jf,
            k: insn.k,
        })
        .collect();
    let program = libc::sock_fprog {
        len: u16::try_from(filters.len()).expect("the program is 17 instructions"),
        filter: filters.as_mut_ptr(),
    };
    // SAFETY: `program` points at `filters`, which outlives the call; the
    // kernel copies the program and keeps no pointer to it.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ATTACH_REUSEPORT_CBPF,
            std::ptr::from_ref(&program).cast(),
            std::mem::size_of::<libc::sock_fprog>() as libc::socklen_t,
        )
    };
    if result == 0 {
        Ok(true)
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn attach(_socket: &UdpSocket) -> io::Result<bool> {
    Ok(false)
}

#[cfg(test)]
mod tests;
