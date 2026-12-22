//! Unix domain sockets on compio.

use std::io;
use std::os::unix::fs::FileTypeExt;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::io::SocketIo;

/// The backlog of a listening socket, as for TCP.
const BACKLOG: i32 = 4096;

/// A Unix domain socket listener on the current slot.
#[derive(Debug)]
pub struct UnixListener {
    inner: compio::net::UnixListener,
    /// An `AF_UNIX` socket, whose peers have credentials (vsock's don't).
    #[cfg_attr(compio_sim, allow(dead_code))]
    unix: bool,
}

impl UnixListener {
    /// Binds to the socket file at `path`, which must not exist.
    pub async fn bind(path: &Path) -> io::Result<Self> {
        // compio-sim simulates sockets made through socket2 too.
        Self::listen_on(socket2::Domain::UNIX, &socket2::SockAddr::unix(path)?)
    }

    /// Binds the abstract Unix socket `name` (Linux): no file, and the name
    /// is free again once the socket closes.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) async fn bind_abstract(name: &[u8]) -> io::Result<Self> {
        #[cfg(not(compio_sim))]
        {
            Self::listen_on(socket2::Domain::UNIX, &abstract_addr(name)?)
        }
        #[cfg(compio_sim)]
        {
            let _ = name;
            Err(not_simulated("abstract Unix sockets"))
        }
    }

    /// Binds vsock port `port` of context `cid` (Linux).
    #[cfg(target_os = "linux")]
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) async fn bind_vsock(cid: u32, port: u32) -> io::Result<Self> {
        #[cfg(not(compio_sim))]
        {
            Self::listen_on(socket2::Domain::VSOCK, &socket2::SockAddr::vsock(cid, port))
        }
        #[cfg(compio_sim)]
        {
            let _ = (cid, port);
            Err(not_simulated("vsock"))
        }
    }

    /// A stream socket of `domain` listening on `addr`. compio takes any
    /// connected stream socket as a Unix stream.
    fn listen_on(domain: socket2::Domain, addr: &socket2::SockAddr) -> io::Result<Self> {
        let socket = socket2::Socket::new(domain, socket2::Type::STREAM, None)?;
        socket.bind(addr)?;
        socket.listen(BACKLOG)?;
        socket.set_nonblocking(true)?;
        let listener = std::os::unix::net::UnixListener::from(std::os::fd::OwnedFd::from(socket));
        Ok(UnixListener {
            inner: compio::net::UnixListener::from_std(listener)?,
            unix: domain == socket2::Domain::UNIX,
        })
    }

    /// Accepts a connection.
    pub async fn accept(&self) -> io::Result<UnixStream> {
        let (stream, _) = self.inner.accept().await?;
        // compio-sim's Unix sockets carry no credentials.
        #[cfg(compio_sim)]
        let peer_cred = None;
        #[cfg(not(compio_sim))]
        let peer_cred = self
            .unix
            .then(|| crate::transport::ucred::of(&stream))
            .flatten();
        Ok(UnixStream {
            peer_cred,
            ..UnixStream::new(stream)
        })
    }
}

/// A Unix domain socket connection with tokio's I/O traits, which h2 takes.
#[derive(Debug)]
pub struct UnixStream {
    io: SocketIo<compio::net::UnixStream>,
    /// The peer's credentials, on a connection a listener accepted.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    peer_cred: Option<crate::transport::UCred>,
}

impl UnixStream {
    fn new(stream: compio::net::UnixStream) -> Self {
        UnixStream {
            io: SocketIo::new(stream, None),
            peer_cred: None,
        }
    }

    /// The credentials of the process at the other end, on a connection
    /// a [`UnixListener`] accepted; `None` on one this side dialed, and
    /// under compio-sim.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) fn peer_cred(&self) -> Option<crate::transport::UCred> {
        self.peer_cred
    }

    /// Connects to the socket file at `path`.
    pub async fn connect(path: &Path) -> io::Result<Self> {
        Ok(Self::new(compio::net::UnixStream::connect(path).await?))
    }

    /// Connects to the abstract Unix socket `name` (Linux).
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cfg_attr(not(feature = "client"), allow(dead_code))]
    pub(crate) async fn connect_abstract(name: &[u8]) -> io::Result<Self> {
        #[cfg(not(compio_sim))]
        {
            let addr = abstract_addr(name)?;
            Ok(Self::new(
                compio::net::UnixStream::connect_addr(&addr).await?,
            ))
        }
        #[cfg(compio_sim)]
        {
            let _ = name;
            Err(not_simulated("abstract Unix sockets"))
        }
    }

    /// Connects to vsock port `port` of context `cid` (Linux).
    #[cfg(target_os = "linux")]
    #[cfg_attr(not(feature = "client"), allow(dead_code))]
    pub(crate) async fn connect_vsock(cid: u32, port: u32) -> io::Result<Self> {
        #[cfg(not(compio_sim))]
        {
            // compio connects Unix sockets only, so the connect is the plain
            // blocking call, on compio's blocking pool rather than the slot.
            let socket = socket2::Socket::new(socket2::Domain::VSOCK, socket2::Type::STREAM, None)?;
            let connected = compio::runtime::spawn_blocking(move || {
                socket
                    .connect(&socket2::SockAddr::vsock(cid, port))
                    .map(|()| socket)
            })
            .await
            .map_err(|_| io::Error::other("the vsock connect panicked"))??; // coverage: unreachable (the blocking vsock connect doesn't panic)
            // coverage: platform (only on hosts with vsock loopback; CI runners have none, so the vsock test skips)
            let stream =
                std::os::unix::net::UnixStream::from(std::os::fd::OwnedFd::from(connected));
            Ok(Self::new(compio::net::UnixStream::from_std(stream)?)) // coverage: platform (only on hosts with vsock loopback; CI runners have none, so the vsock test skips)
        }
        #[cfg(compio_sim)]
        {
            let _ = (cid, port);
            Err(not_simulated("vsock"))
        }
    }
}

/// The address of the abstract Unix socket `name`: a leading NUL, then the
/// name.
#[cfg(all(any(target_os = "linux", target_os = "android"), not(compio_sim)))]
fn abstract_addr(name: &[u8]) -> io::Result<socket2::SockAddr> {
    use std::os::unix::ffi::OsStrExt;

    let mut path = Vec::with_capacity(name.len() + 1);
    path.push(0);
    path.extend_from_slice(name);
    socket2::SockAddr::unix(std::ffi::OsStr::from_bytes(&path))
}

/// The error for a socket kind compio-sim doesn't simulate.
#[cfg(all(any(target_os = "linux", target_os = "android"), compio_sim))]
fn not_simulated(what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!("compio-sim doesn't simulate {what}"),
    )
}

impl AsyncRead for UnixStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let available = ready!(self.io.poll_fill_buf(cx))?;
        #[cfg_attr(not(compio_sim), allow(unused_mut))]
        let mut len = available.len().min(buf.remaining());
        // `grpc.transport.read`, as on TCP.
        #[cfg(compio_sim)]
        match super::sim::fault::io(super::sim::fault::Site::Read) {
            Some(super::sim::fault::IoAct::Fail(error)) => return Poll::Ready(Err(error)),
            Some(super::sim::fault::IoAct::Short) => len = len.min(1),
            None => {}
        }
        buf.put_slice(&available[..len]);
        self.io.consume(len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for UnixStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        // `grpc.transport.write`, as on TCP.
        #[cfg(compio_sim)]
        let buf = match super::sim::fault::io(super::sim::fault::Site::Write) {
            Some(super::sim::fault::IoAct::Fail(error)) => return Poll::Ready(Err(error)),
            Some(super::sim::fault::IoAct::Short) => &buf[..buf.len().min(1)],
            None => buf,
        };
        self.io.poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.poll_close(cx)
    }
}

/// Removes the socket file at `path`. Fails, removing nothing, if `path` is
/// not a socket.
pub async fn remove_unix_socket(path: &Path) -> io::Result<()> {
    #[cfg(not(compio_sim))]
    {
        remove_socket_file(path)
    }
    // Under compio-sim the file lives on the simulated machine's disk.
    #[cfg(compio_sim)]
    {
        let file_type = compio::fs::symlink_metadata(path).await?.file_type();
        if !file_type.is_socket() {
            return Err(not_a_socket(path));
        }
        compio::fs::remove_file(path).await
    }
}

/// Removes the socket file at `path` if it is a socket, from code that
/// cannot wait (a `Drop`); errors are ignored. Under compio-sim, a task on
/// this slot removes it.
pub fn remove_unix_socket_later(path: &Path) {
    #[cfg(not(compio_sim))]
    {
        let _ = remove_socket_file(path);
    }
    #[cfg(compio_sim)]
    {
        let path = path.to_owned();
        compio::runtime::spawn(async move {
            let _ = remove_unix_socket(&path).await;
        })
        .detach();
    }
}

#[cfg(not(compio_sim))]
fn remove_socket_file(path: &Path) -> io::Result<()> {
    if !std::fs::symlink_metadata(path)?.file_type().is_socket() {
        return Err(not_a_socket(path));
    }
    std::fs::remove_file(path)
}

fn not_a_socket(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("{} exists and is not a socket", path.display()),
    )
}
