//! I/O that notes when it last read, for keep-alive and idle timers, and
//! how much, for the BDP estimator.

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
    /// Set once the peer's first frame shows to be SETTINGS: an HTTP/2
    /// peer has spoken (and not, say, a TLS alert or an HTTP/1 reply).
    has_read: Rc<Cell<bool>>,
    /// The first bytes read, up to a frame header's type byte.
    head: u8,
    /// Bytes read so far.
    read: Rc<Cell<u64>>,
}

impl<I> TrackedIo<I> {
    pub(crate) fn new(io: I) -> (Self, Rc<Cell<Instant>>) {
        let last_read = Rc::new(Cell::new(rt::now()));
        (
            TrackedIo {
                io,
                last_read: last_read.clone(),
                has_read: Rc::default(),
                head: 0,
                read: Rc::default(),
            },
            last_read,
        )
    }

    /// Set once the peer's first frame shows to be SETTINGS: the peer
    /// speaks HTTP/2 and has sent its preface.
    #[cfg(feature = "client")]
    pub(crate) fn has_read(&self) -> Rc<Cell<bool>> {
        self.has_read.clone()
    }

    /// The count of bytes read so far.
    pub(crate) fn bytes_read(&self) -> Rc<Cell<u64>> {
        self.read.clone()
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
        let n = buf.filled().len() - before;
        if n > 0 {
            self.read.set(self.read.get() + n as u64);
            self.last_read.set(rt::now());
            // The frame header's type is its fourth byte; SETTINGS is 0x4.
            let fresh = &buf.filled()[before..];
            let seen = usize::from(self.head);
            if seen < 4 {
                if let Some(&0x4) = fresh.get(3 - seen) {
                    self.has_read.set(true);
                }
                self.head = (seen + n).min(4) as u8;
            }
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
