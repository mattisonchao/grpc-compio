//! The listening sockets of the slots, bound with `SO_REUSEPORT`.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use super::bind::Shape;
use crate::server::listen_defaults;
use crate::server::listen_defaults::ListenSettings;

/// A listening socket with `SO_REUSEADDR` (so it binds a port that still has
/// connections from an earlier listener) and `SO_REUSEPORT`, with the
/// server's `settings`: by default dual stack on IPv6 and with the system's
/// largest backlog ([`listen_defaults`]).
pub(super) fn reuse_port_socket(
    addr: SocketAddr,
    settings: ListenSettings,
) -> io::Result<std::net::TcpListener> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    listen_defaults::set_ip_versions(&socket, addr, settings.only_v6)?;
    socket.bind(&addr.into())?;
    socket.listen(settings.backlog())?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

/// Fails with `AddrInUse` if another socket already holds `shape`'s
/// address, a port asked for, on TCP or UDP as `shape` listens. The slots
/// bind it with `SO_REUSEPORT`, and a socket of another process of the same
/// user (or of another server in this one) that set it too would take them
/// into its group without an error, and share their connections or
/// datagrams.
///
/// A probe without `SO_REUSEPORT` can't join a group, so it fails where
/// the slots would join one. Otherwise it is bound as the slots' sockets
/// are: the IP versions the server takes on IPv6, and, for TCP,
/// `SO_REUSEADDR`, so the connections an earlier server left (in TIME_WAIT)
/// don't count, nor (on Linux) a socket bound with it that doesn't listen.
/// It is closed again before the slots bind: a socket that takes the port
/// in between still joins them, a window nothing short of the kernel
/// closes.
pub(super) fn check_unheld(shape: Shape) -> io::Result<()> {
    let Shape {
        addr,
        tcp,
        udp,
        settings,
    } = shape;
    if tcp {
        let probe = socket2::Socket::new(
            socket2::Domain::for_address(addr),
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )?;
        #[cfg(not(windows))]
        probe.set_reuse_address(true)?;
        listen_defaults::set_ip_versions(&probe, addr, settings.only_v6)?;
        probe
            .bind(&addr.into())
            .map_err(|error| held(error, "TCP"))?;
    }
    #[cfg(feature = "http3")]
    if udp {
        crate::transport::http3::reuseport::check_unheld(addr, settings.only_v6)
            .map_err(|error| held(error, "UDP"))?;
    }
    #[cfg(not(feature = "http3"))]
    let _ = udp;
    Ok(())
}

/// [`check_unheld`], probed again while the port is held, until `limit`
/// has passed ([`listen_defaults::while_held`]): a server started again at
/// once after a crash finds its old sockets still open for a moment.
pub(super) async fn wait_unheld(shape: Shape, limit: Duration) -> io::Result<()> {
    listen_defaults::while_held(limit, move || async move { check_unheld(shape) }).await
}

/// A probe's bind `error`, saying why a port in use fails the start.
fn held(error: io::Error, protocol: &str) -> io::Error {
    if error.kind() != io::ErrorKind::AddrInUse {
        return error;
    }
    io::Error::new(
        io::ErrorKind::AddrInUse,
        format!(
            "another socket holds the {protocol} port ({error}); \
             the slots would share it with SO_REUSEPORT"
        ),
    )
}

/// The first slot's TCP listener of a server with HTTP/3, whose port the UDP
/// sockets share. With port 0, a port that no TCP or UDP socket holds:
/// the kernel's pick for a TCP listener can be a UDP port another
/// reuseport group holds, which the UDP sockets would join. A plain bind
/// (no `SO_REUSEPORT`, no `SO_REUSEADDR`) gets only a free port, so each
/// candidate is checked that way for both protocols; a few tries cover
/// the rare port the other protocol holds.
#[cfg(feature = "http3")]
pub(super) fn first_socket_with_http3(
    addr: SocketAddr,
    settings: ListenSettings,
) -> io::Result<std::net::TcpListener> {
    if addr.port() != 0 {
        return reuse_port_socket(addr, settings);
    }
    let mut last = None;
    for _ in 0..16 {
        let port = crate::transport::http3::reuseport::unshared_port(addr)?;
        let candidate = SocketAddr::new(addr.ip(), port);
        // Dropped before the listener binds: only checks the port is free.
        match std::net::TcpListener::bind(candidate) {
            Ok(_free) => {}
            // coverage: unreachable (race: another process holds the probed port)
            Err(error) => {
                last = Some(error);
                continue;
            }
        }
        match reuse_port_socket(candidate, settings) {
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => last = Some(error), // coverage: unreachable (race: other processes take every port the search probes)
            bound => return bound,
        }
    }
    Err(last.unwrap_or_else(|| io::Error::from(io::ErrorKind::AddrInUse))) // coverage: unreachable (race: other processes take every port the search probes)
}

/// The listening sockets of `slots` slots, all on `addr`'s port with
/// `SO_REUSEPORT`. With port 0, the port is one no socket holds: the
/// kernel's own pick for a reuseport socket can be a port another process
/// of the same user holds in a reuseport group, which the slots would join
/// or fail to share, and a later slot's bind can lose the port to another
/// process. So a free port is found with a plain bind, the slots bind it,
/// and a port lost on the way is tried again with another.
pub(super) fn reuse_port_sockets(
    addr: SocketAddr,
    slots: usize,
    settings: ListenSettings,
) -> io::Result<Vec<std::net::TcpListener>> {
    reuse_port_sockets_probing(addr, slots, settings, &mut || free_tcp_port(addr))
}

/// [`reuse_port_sockets`], with the free ports port 0 tries coming from
/// `probe`.
pub(super) fn reuse_port_sockets_probing(
    addr: SocketAddr,
    slots: usize,
    settings: ListenSettings,
    probe: &mut dyn FnMut() -> io::Result<u16>,
) -> io::Result<Vec<std::net::TcpListener>> {
    let bind = |addr: SocketAddr| -> io::Result<Vec<std::net::TcpListener>> {
        (0..slots)
            .map(|_| reuse_port_socket(addr, settings))
            .collect()
    };
    if addr.port() != 0 {
        return bind(addr);
    }
    let mut tries = 0;
    loop {
        let candidate = SocketAddr::new(addr.ip(), probe()?);
        tries += 1;
        match bind(candidate) {
            // Lost to another process: another port, unless out of tries.
            Err(error) if error.kind() == io::ErrorKind::AddrInUse && tries < PORT_TRIES => {}
            bound => return bound,
        }
    }
}

/// How many free ports a bind for every slot tries before it gives up.
pub(super) const PORT_TRIES: usize = 16;

/// A TCP port on `addr`'s IP that no socket holds now: a plain bind (no
/// `SO_REUSEADDR`, no `SO_REUSEPORT`) gets only such a port. The socket is
/// closed again; the slots bind the port next.
pub(super) fn free_tcp_port(addr: SocketAddr) -> io::Result<u16> {
    let probe = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    // Free for both IP versions, whichever the slots take.
    listen_defaults::set_dual_stack(&probe, addr);
    probe.bind(&SocketAddr::new(addr.ip(), 0).into())?;
    // Bound to an IP address, it has one.
    Ok(probe
        .local_addr()?
        .as_socket()
        .map_or(0, |local| local.port()))
}

#[cfg(all(test, not(compio_sim)))]
mod tests;
