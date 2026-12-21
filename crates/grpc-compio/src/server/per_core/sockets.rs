//! The listening sockets of the cores, bound with `SO_REUSEPORT`.

use std::io;
use std::net::SocketAddr;

/// A listening socket with `SO_REUSEADDR` (so it binds a port that still has
/// connections from an earlier listener) and `SO_REUSEPORT`.
pub(super) fn reuse_port_socket(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

/// The first TCP listener of `serve_per_core_http3`, whose port the UDP
/// sockets share. With port 0, a port that no TCP or UDP socket holds:
/// the kernel's pick for a TCP listener can be a UDP port another
/// reuseport group holds, which the UDP sockets would join. A plain bind
/// (no `SO_REUSEPORT`, no `SO_REUSEADDR`) gets only a free port, so each
/// candidate is checked that way for both protocols; a few tries cover
/// the rare port the other protocol holds.
#[cfg(feature = "http3")]
pub(super) fn per_core_http3_first_socket(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    if addr.port() != 0 {
        return reuse_port_socket(addr);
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
        match reuse_port_socket(candidate) {
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => last = Some(error), // coverage: unreachable (race: other processes take every port the search probes)
            bound => return bound,
        }
    }
    Err(last.unwrap_or_else(|| io::Error::from(io::ErrorKind::AddrInUse))) // coverage: unreachable (race: other processes take every port the search probes)
}
