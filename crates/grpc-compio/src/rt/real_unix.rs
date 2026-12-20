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

/// A Unix domain socket listener on the current core.
#[derive(Debug)]
pub struct UnixListener {
    inner: compio::net::UnixListener,
}

impl UnixListener {
    /// Binds to the socket file at `path`, which must not exist.
    pub async fn bind(path: &Path) -> io::Result<Self> {
        // compio-sim simulates sockets made through socket2 too.
        let socket = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
        socket.bind(&socket2::SockAddr::unix(path)?)?;
        socket.listen(BACKLOG)?;
        socket.set_nonblocking(true)?;
        let listener = std::os::unix::net::UnixListener::from(std::os::fd::OwnedFd::from(socket));
        Ok(UnixListener {
            inner: compio::net::UnixListener::from_std(listener)?,
        })
    }

    /// Accepts a connection.
    pub async fn accept(&self) -> io::Result<UnixStream> {
        let (stream, _) = self.inner.accept().await?;
        // compio-sim's Unix sockets carry no credentials.
        #[cfg(compio_sim)]
        let peer_cred = None;
        #[cfg(not(compio_sim))]
        let peer_cred = crate::transport::ucred::of(&stream);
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
/// this core removes it.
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
