//! Unix domain sockets on compio.

use std::io;
use std::os::unix::fs::FileTypeExt;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use compio_io::compat::AsyncStream;
use futures_io::AsyncBufRead;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The backlog of a listening socket, as for TCP.
#[cfg(not(compio_sim))]
const BACKLOG: i32 = 4096;

/// A Unix domain socket listener on the current core.
#[derive(Debug)]
pub struct UnixListener {
    inner: compio::net::UnixListener,
}

impl UnixListener {
    /// Binds to the socket file at `path`, which must not exist.
    pub async fn bind(path: &Path) -> io::Result<Self> {
        #[cfg(not(compio_sim))]
        {
            let socket = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
            socket.bind(&socket2::SockAddr::unix(path)?)?;
            socket.listen(BACKLOG)?;
            socket.set_nonblocking(true)?;
            let listener =
                std::os::unix::net::UnixListener::from(std::os::fd::OwnedFd::from(socket));
            Ok(UnixListener {
                inner: compio::net::UnixListener::from_std(listener)?,
            })
        }
        // Under compio-sim the socket is the simulated machine's, so it is
        // bound through compio.
        #[cfg(compio_sim)]
        {
            Ok(UnixListener {
                inner: compio::net::UnixListener::bind(path).await?,
            })
        }
    }

    /// Accepts a connection.
    pub async fn accept(&self) -> io::Result<UnixStream> {
        let (stream, _) = self.inner.accept().await?;
        Ok(UnixStream::new(stream))
    }
}

/// A Unix domain socket connection with tokio's I/O traits, which h2 takes.
#[derive(Debug)]
pub struct UnixStream {
    io: Pin<Box<AsyncStream<compio::net::UnixStream>>>,
}

impl UnixStream {
    fn new(stream: compio::net::UnixStream) -> Self {
        UnixStream {
            io: Box::pin(AsyncStream::new(stream)),
        }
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
        let stream = &mut self.io;
        let available = ready!(stream.as_mut().poll_fill_buf(cx))?;
        let len = available.len().min(buf.remaining());
        buf.put_slice(&available[..len]);
        stream.as_mut().consume(len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for UnixStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures_io::AsyncWrite::poll_write(self.io.as_mut(), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_flush(self.io.as_mut(), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_close(self.io.as_mut(), cx)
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
