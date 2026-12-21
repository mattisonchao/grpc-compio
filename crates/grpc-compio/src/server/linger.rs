//! Closing an HTTP/2 connection without losing what was last sent on it.
//!
//! A TCP socket closed while bytes from the peer are still unread is reset
//! (RST), not closed (FIN), as Linux does, and the client may then never
//! see what came just before, such as a GOAWAY. So once h2 is done with a
//! connection, the server shuts down its write side and reads, and drops,
//! what the client still sends, until the client closes or [`LINGER`]
//! passes.

use std::cell::RefCell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

use crate::rt;

/// How long a connection the server is done with waits for its client to
/// close it.
pub(crate) const LINGER: Duration = Duration::from_secs(1);

/// One connection's I/O, shared by h2 and [`close`], which takes it back
/// once h2 has dropped its handle.
pub(crate) struct Shared<I>(Rc<RefCell<I>>);

impl<I> Shared<I> {
    /// Two handles to `io`: one for h2, one for [`close`].
    pub(crate) fn new(io: I) -> (Self, Self) {
        let io = Rc::new(RefCell::new(io));
        (Shared(io.clone()), Shared(io))
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for Shared<I> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0.borrow_mut()).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for Shared<I> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0.borrow_mut()).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0.borrow_mut()).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.borrow().is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0.borrow_mut()).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0.borrow_mut()).poll_shutdown(cx)
    }
}

/// Closes the connection once h2 is done with it: shuts down the write
/// side, so what was sent goes out before a FIN, then reads until the
/// client closes, for at most [`LINGER`], so nothing it sent is left
/// unread when the socket closes.
pub(crate) async fn close<I: AsyncRead + AsyncWrite + Unpin>(io: Shared<I>) {
    // h2 still holding its handle would mean it still runs; leave it be.
    let Ok(io) = Rc::try_unwrap(io.0) else {
        return;
    };
    let mut io = io.into_inner();
    let _ = rt::timeout(LINGER, async move {
        // Already shut down by h2, or reset by the client: the reads below
        // find out.
        let _ = io.shutdown().await;
        let mut buf = [0; 4096];
        while let Ok(n) = io.read(&mut buf).await {
            if n == 0 {
                break;
            }
        }
    })
    .await;
}

#[cfg(test)]
mod tests;
