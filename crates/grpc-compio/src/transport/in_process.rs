//! The in-process transport: a server and its clients on the same core,
//! connected by in-memory byte pipes that h2 runs over, so every call keeps
//! its HTTP/2 semantics (flow control, resets, GOAWAY) without a socket.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::rt::TryWithLocal;

/// The most unread bytes a pipe holds before its writer waits, as a socket
/// buffer.
const PIPE_CAPACITY: usize = 256 * 1024;

/// The in-process listeners of this core, by id: one map per thread, or per
/// simulated core under compio-sim, whose cores all run on one thread.
/// Ids are random, so another core's id never names one of these.
type Listeners = RefCell<HashMap<u64, Weak<Backlog>>>;

crate::rt::core_local! {
    static LISTENERS: Listeners = RefCell::new(HashMap::new());
}

/// Forgets listener `id`, if this core still has its registry.
fn forget(id: u64) {
    let _ = LISTENERS.try_with_local(|l| l.borrow_mut().remove(&id));
}

#[derive(Default)]
struct Backlog {
    queue: RefCell<VecDeque<DuplexStream>>,
    acceptor: RefCell<Option<Waker>>,
}

/// The server end of the in-process transport.
#[derive(Debug)]
pub(crate) struct InProcessListener {
    id: u64,
    backlog: Rc<Backlog>,
}

impl std::fmt::Debug for Backlog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Backlog")
            .field("queued", &self.queue.borrow().len())
            .finish()
    }
}

impl InProcessListener {
    /// A new listener, with the id clients dial it by.
    pub(crate) fn new() -> Self {
        let id = crate::rt::random_u64();
        let backlog = Rc::new(Backlog::default());
        LISTENERS.with(|l| l.borrow_mut().insert(id, Rc::downgrade(&backlog)));
        InProcessListener { id, backlog }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) async fn accept(&self) -> io::Result<DuplexStream> {
        std::future::poll_fn(|cx| match self.backlog.queue.borrow_mut().pop_front() {
            Some(stream) => Poll::Ready(Ok(stream)),
            None => {
                *self.backlog.acceptor.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}

impl Drop for InProcessListener {
    fn drop(&mut self) {
        forget(self.id);
        // Connections never accepted are refused.
        let queued = std::mem::take(&mut *self.backlog.queue.borrow_mut());
        drop(queued);
    }
}

/// Connects to the in-process listener `id`, which must be on this core.
pub(crate) fn connect(id: u64) -> io::Result<DuplexStream> {
    let backlog = LISTENERS
        .with(|l| l.borrow().get(&id).and_then(Weak::upgrade))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::ConnectionRefused,
                "no in-process server listens on this core",
            )
        })?;
    let (client, server) = duplex();
    backlog.queue.borrow_mut().push_back(server);
    if let Some(waker) = backlog.acceptor.borrow_mut().take() {
        waker.wake();
    }
    Ok(client)
}

/// One direction of a connection.
#[derive(Default)]
struct Pipe {
    buf: BytesMut,
    /// The writer shut down or went away: after `buf`, the reader sees EOF.
    closed: bool,
    /// The reader went away: writes fail.
    reader_gone: bool,
    reader: Option<Waker>,
    writer: Option<Waker>,
}

impl Pipe {
    fn wake_reader(&mut self) {
        if let Some(w) = self.reader.take() {
            w.wake();
        }
    }

    fn wake_writer(&mut self) {
        if let Some(w) = self.writer.take() {
            w.wake();
        }
    }
}

/// One end of an in-memory, bidirectional byte stream.
pub(crate) struct DuplexStream {
    incoming: Rc<RefCell<Pipe>>,
    outgoing: Rc<RefCell<Pipe>>,
}

impl std::fmt::Debug for DuplexStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuplexStream").finish_non_exhaustive()
    }
}

/// Two connected ends.
fn duplex() -> (DuplexStream, DuplexStream) {
    let a = Rc::new(RefCell::new(Pipe::default()));
    let b = Rc::new(RefCell::new(Pipe::default()));
    (
        DuplexStream {
            incoming: a.clone(),
            outgoing: b.clone(),
        },
        DuplexStream {
            incoming: b,
            outgoing: a,
        },
    )
}

impl AsyncRead for DuplexStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut pipe = self.incoming.borrow_mut();
        if pipe.buf.is_empty() {
            if pipe.closed {
                return Poll::Ready(Ok(()));
            }
            pipe.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = pipe.buf.len().min(buf.remaining());
        buf.put_slice(&pipe.buf[..n]);
        pipe.buf.advance(n);
        pipe.wake_writer();
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for DuplexStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut pipe = self.outgoing.borrow_mut();
        if pipe.reader_gone || pipe.closed {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let room = PIPE_CAPACITY.saturating_sub(pipe.buf.len());
        if room == 0 {
            pipe.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = buf.len().min(room);
        pipe.buf.extend_from_slice(&buf[..n]);
        pipe.wake_reader();
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut pipe = self.outgoing.borrow_mut();
        pipe.closed = true;
        pipe.wake_reader();
        Poll::Ready(Ok(()))
    }
}

impl Drop for DuplexStream {
    fn drop(&mut self) {
        let mut out = self.outgoing.borrow_mut();
        out.closed = true;
        out.wake_reader();
        drop(out);
        let mut inc = self.incoming.borrow_mut();
        inc.reader_gone = true;
        inc.wake_writer();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn bytes_flow_both_ways_with_backpressure_and_eof() {
        crate::rt::test(|| async {
            let (mut a, mut b) = duplex();
            let big = vec![7u8; PIPE_CAPACITY * 3];
            let writer = crate::rt::spawn(async move {
                a.write_all(&big).await.unwrap();
                a.shutdown().await.unwrap();
                a
            });
            let mut got = Vec::new();
            b.read_to_end(&mut got).await.unwrap();
            assert_eq!(got.len(), PIPE_CAPACITY * 3);
            let a = writer.await.unwrap();
            drop(a);
            assert!(b.write_all(b"x").await.is_err(), "the peer is gone");
        });
    }

    /// An empty write takes nothing and doesn't wait for room.
    #[test]
    fn an_empty_write_takes_nothing() {
        crate::rt::test(|| async {
            let (mut a, _b) = duplex();
            assert_eq!(a.write(b"").await.unwrap(), 0);
        });
    }

    /// The listener shows its queue's length; a stream, only its type.
    #[test]
    fn debug_shows_the_backlog_length() {
        let listener = InProcessListener::new();
        let stream = connect(listener.id()).unwrap();
        let shown = format!("{listener:?}");
        assert!(shown.contains("Backlog { queued: 1 }"), "{shown}");
        assert_eq!(format!("{stream:?}"), "DuplexStream { .. }");
    }

    #[test]
    fn dialing_a_dropped_listener_is_refused() {
        let listener = InProcessListener::new();
        let id = listener.id();
        assert!(connect(id).is_ok());
        drop(listener);
        let err = connect(id).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
    }
}
