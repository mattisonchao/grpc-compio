//! I/O that notes when it last read, for keep-alive and idle timers.

use std::cell::Cell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};
use std::time::Instant;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::rt;

pub(crate) struct TrackedIo<I> {
    io: I,
    last_read: Rc<Cell<Instant>>,
    /// Set once anything has been read.
    has_read: Rc<Cell<bool>>,
}

impl<I> TrackedIo<I> {
    pub(crate) fn new(io: I) -> (Self, Rc<Cell<Instant>>) {
        let last_read = Rc::new(Cell::new(rt::now()));
        (
            TrackedIo {
                io,
                last_read: last_read.clone(),
                has_read: Rc::default(),
            },
            last_read,
        )
    }

    /// Set once anything has been read: the peer has spoken.
    #[cfg(feature = "client")]
    pub(crate) fn has_read(&self) -> Rc<Cell<bool>> {
        self.has_read.clone()
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for TrackedIo<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        if buf.filled().len() > before {
            self.last_read.set(rt::now());
            self.has_read.set(true);
        }
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for TrackedIo<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
