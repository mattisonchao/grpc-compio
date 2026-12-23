//! A connection's stream as hyper reads it, watched by the connection
//! task: it reads ahead while a call runs, to see the client leave when
//! hyper isn't reading, and it can end the reads when the server shuts
//! down.

use std::cell::RefCell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// How much it reads ahead of hyper at most.
const READ_AHEAD: usize = 8 * 1024;

/// The stream, for hyper.
pub(crate) struct Watched<I>(Rc<RefCell<Inner<I>>>);

/// The connection task's hold on the stream.
pub(crate) struct Lookout<I>(Rc<RefCell<Inner<I>>>);

struct Inner<I> {
    io: I,
    /// Read ahead, not yet taken by hyper.
    ahead: BytesMut,
    /// The client closed its side, or the stream failed.
    ended: bool,
    /// Reads end here: hyper sees the stream's end.
    cut: bool,
    /// hyper wrote since it last flushed: an answer is still going out.
    unflushed: bool,
    /// Reads end once what hyper wrote is out.
    cut_when_flushed: bool,
}

/// `io`, for hyper and for the connection task.
pub(crate) fn watched<I>(io: I) -> (Watched<I>, Lookout<I>) {
    let inner = Rc::new(RefCell::new(Inner {
        io,
        ahead: BytesMut::new(),
        ended: false,
        cut: false,
        unflushed: false,
        cut_when_flushed: false,
    }));
    (Watched(inner.clone()), Lookout(inner))
}

impl<I: AsyncRead + Unpin> Lookout<I> {
    /// Ready once the client has gone: its side closed or the stream
    /// failed. Reads ahead of hyper to see it, up to a limit.
    pub(crate) fn poll_gone(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut inner = self.0.borrow_mut();
        loop {
            if inner.ended {
                return Poll::Ready(());
            }
            if inner.cut || inner.ahead.len() >= READ_AHEAD {
                return Poll::Pending;
            }
            let mut chunk = [0u8; 4096];
            let mut read = ReadBuf::new(&mut chunk);
            match Pin::new(&mut inner.io).poll_read(cx, &mut read) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) if read.filled().is_empty() => inner.ended = true,
                Poll::Ready(Ok(())) => {
                    let filled = read.filled().len();
                    inner.ahead.extend_from_slice(&chunk[..filled]);
                }
                Poll::Ready(Err(error)) => {
                    tracing::debug!(%error, "HTTP/1.1 connection failed");
                    inner.ended = true;
                }
            }
        }
    }
}

impl<I> Lookout<I> {
    /// Ends the reads: hyper sees the end of the stream, after what it
    /// already has. While an answer is still going out, only once it is:
    /// at the end of the reads, hyper would give the connection up and drop
    /// the rest of the answer.
    pub(crate) fn cut(&self) {
        let mut inner = self.0.borrow_mut();
        if inner.unflushed {
            inner.cut_when_flushed = true;
        } else {
            inner.cut = true;
        }
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for Watched<I> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut inner = self.0.borrow_mut();
        if inner.cut {
            return Poll::Ready(Ok(()));
        }
        if !inner.ahead.is_empty() {
            let len = inner.ahead.len().min(buf.remaining());
            buf.put_slice(&inner.ahead[..len]);
            inner.ahead.advance(len);
            return Poll::Ready(Ok(()));
        }
        if inner.ended {
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut inner.io).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for Watched<I> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut inner = self.0.borrow_mut();
        inner.unflushed = true;
        Pin::new(&mut inner.io).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut inner = self.0.borrow_mut();
        let flushed = Pin::new(&mut inner.io).poll_flush(cx);
        if let Poll::Ready(Ok(())) = flushed {
            inner.unflushed = false;
            if inner.cut_when_flushed {
                inner.cut = true;
            }
        }
        flushed
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0.borrow_mut().io).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.borrow().io.is_write_vectored()
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let mut inner = self.0.borrow_mut();
        inner.unflushed = true;
        Pin::new(&mut inner.io).poll_write_vectored(cx, bufs)
    }
}

#[cfg(test)]
mod tests;
