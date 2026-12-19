//! Byte streams the application brings: what a client
//! [`Connector`](crate::client::Connector) dials and what a server's
//! [`Accepted`](crate::transport::Accepted) connections carry.
//!
//! grpc-compio runs HTTP/2 (and TLS) over the [`AsyncRead`] and
//! [`AsyncWrite`] traits re-exported here (tokio's, which h2 and rustls work
//! with; no tokio runtime is involved). A stream with compio's own
//! owned-buffer traits, such as `compio::net::TcpStream`, is wrapped in
//! [`CompioIo`].

#[cfg(not(grpc_compio_sim))]
use std::io;
#[cfg(not(grpc_compio_sim))]
use std::pin::Pin;
#[cfg(not(grpc_compio_sim))]
use std::task::{Context, Poll, ready};

pub use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A byte stream HTTP/2 can run on, boxed: the one type behind every
/// custom connection, so it costs one allocation and one indirect call per
/// read or write, and only on custom connections.
pub(crate) trait Io: AsyncRead + AsyncWrite + Unpin + 'static {}

impl<T: AsyncRead + AsyncWrite + Unpin + 'static> Io for T {}

pub(crate) type BoxIo = Box<dyn Io>;

/// A stream with compio's completion-based traits (`compio::io::AsyncRead`
/// and `AsyncWrite` on its split halves, as `compio::net::TcpStream` and
/// `UnixStream` have), seen through the [`AsyncRead`] and [`AsyncWrite`]
/// traits grpc-compio runs HTTP/2 on.
///
/// Reads go through a buffer compio owns and are copied out once, as for
/// grpc-compio's own TCP connections.
///
/// ```no_run
/// # async fn run() -> std::io::Result<()> {
/// use grpc_compio::transport::CompioIo;
///
/// let stream = compio::net::TcpStream::connect("127.0.0.1:50051").await?;
/// let io = CompioIo::new(stream);
/// # let _ = io;
/// # Ok(())
/// # }
/// ```
///
/// Not available under the deterministic simulator, which has no compio.
#[cfg(not(grpc_compio_sim))]
pub struct CompioIo<S: compio_io::util::Splittable> {
    stream: Pin<Box<compio_io::compat::AsyncStream<S>>>,
}

#[cfg(not(grpc_compio_sim))]
impl<S: compio_io::util::Splittable> std::fmt::Debug for CompioIo<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompioIo").finish_non_exhaustive()
    }
}

#[cfg(not(grpc_compio_sim))]
impl<S> CompioIo<S>
where
    S: compio_io::util::Splittable + 'static,
    S::ReadHalf: compio_io::AsyncRead + Unpin,
    S::WriteHalf: compio_io::AsyncWrite + Unpin,
{
    /// Wraps `stream`.
    pub fn new(stream: S) -> Self {
        CompioIo {
            stream: Box::pin(compio_io::compat::AsyncStream::new(stream)),
        }
    }
}

#[cfg(not(grpc_compio_sim))]
impl<S> AsyncRead for CompioIo<S>
where
    S: compio_io::util::Splittable + 'static,
    S::ReadHalf: compio_io::AsyncRead + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        use futures_io::AsyncBufRead;
        let buffered = ready!(self.stream.as_mut().poll_fill_buf(cx))?;
        // Empty means end of stream, which an unchanged `out` reports.
        let n = buffered.len().min(out.remaining());
        out.put_slice(&buffered[..n]);
        self.stream.as_mut().consume(n);
        Poll::Ready(Ok(()))
    }
}

#[cfg(not(grpc_compio_sim))]
impl<S> AsyncWrite for CompioIo<S>
where
    S: compio_io::util::Splittable + 'static,
    S::WriteHalf: compio_io::AsyncWrite + Unpin,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        use futures_io::AsyncWrite as _;
        self.stream.as_mut().poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        use futures_io::AsyncWrite as _;
        self.stream.as_mut().poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        use futures_io::AsyncWrite as _;
        self.stream.as_mut().poll_close(cx)
    }
}
