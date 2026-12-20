//! The I/O under [`TcpStream`](super::TcpStream) and
//! [`UnixStream`](super::UnixStream): a compio socket as a buffered reader
//! and a writer.
//!
//! compio does completion-based I/O into buffers it owns. Reads take one of
//! two paths, chosen per connection when it is wrapped:
//!
//! - **Pooled** (io_uring, and compio-sim): each read takes a buffer from the
//!   runtime's provided-buffer pool (an io_uring buffer ring) when data
//!   arrives, and gives it back once the bytes are consumed. An idle
//!   connection holds no read buffer. When the pool is empty, the read
//!   falls back to a buffer of its own for that one read.
//! - **Buffered** (the polling driver, or a pool that can't be set up):
//!   compio's `AsyncStream`, with a read buffer per connection. A pooled
//!   read on the polling driver takes its buffer when it is submitted, so an
//!   idle connection would hold one anyway, and it would gain nothing.
//!
//! Writes go through compio's `AsyncWriteStream` either way.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use compio::BufResult;
use compio::driver::BufferRef;
use compio_io::compat::{AsyncStream, AsyncWriteStream};
use compio_io::util::Splittable;
use futures_io::{AsyncBufRead, AsyncWrite};

use super::zerocopy::ZeroCopyWriter;

/// The size of each buffer in the pools of the runtimes grpc-compio starts
/// itself (see [`block_on`](super::block_on)), and of a fallback read.
pub(crate) const POOL_BUFFER_LEN: usize = 8 * 1024;

/// The number of buffers in those pools: 1 MiB per core, the read buffers
/// of 128 busy connections at once. Idle connections take none.
pub(crate) const POOL_BUFFERS: u16 = 128;

/// Bytes one read delivered: from the runtime's pool, or, when the pool was
/// empty, from a buffer of the read's own.
pub(crate) enum Chunk {
    /// A pool buffer, back in the pool when dropped.
    Pooled(BufferRef),
    /// A buffer of its own.
    Owned(Vec<u8>),
}

impl AsRef<[u8]> for Chunk {
    fn as_ref(&self) -> &[u8] {
        match self {
            Chunk::Pooled(buffer) => buffer,
            Chunk::Owned(buffer) => buffer,
        }
    }
}

/// A read in flight: the next chunk, or `None` at the end of the stream.
type ChunkFuture = Pin<Box<dyn Future<Output = io::Result<Option<Chunk>>>>>;

/// Where a [`PooledReader`] gets its chunks: a socket, or a test's script.
pub(crate) trait ChunkSource {
    /// Starts the next read.
    fn read(&self) -> ChunkFuture;
}

/// A compio socket that pooled reads work on.
pub(crate) trait PooledSocket:
    Clone + Unpin + compio_io::AsyncRead + compio_io::AsyncWrite + 'static
{
    /// Reads once into a pool buffer, or into a buffer of its own when the
    /// pool is empty.
    fn read_chunk(self) -> impl Future<Output = io::Result<Option<Chunk>>> + 'static;
}

/// A managed read, falling back to an ordinary one when the pool is empty
/// (io_uring's `ENOBUFS`, or the fallback pool's, both `ResourceBusy`).
macro_rules! pooled_socket {
    ($socket:ty) => {
        impl PooledSocket for $socket {
            async fn read_chunk(self) -> io::Result<Option<Chunk>> {
                use compio_io::{AsyncRead, AsyncReadManaged};
                match (&self).read_managed(0).await {
                    Ok(Some(buffer)) if !buffer.is_empty() => Ok(Some(Chunk::Pooled(buffer))),
                    Ok(_) => Ok(None),
                    Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {
                        let buffer = Vec::with_capacity(POOL_BUFFER_LEN);
                        let BufResult(read, buffer) = (&self).read(buffer).await;
                        match read? {
                            0 => Ok(None),
                            _ => Ok(Some(Chunk::Owned(buffer))),
                        }
                    }
                    Err(error) => Err(error),
                }
            }
        }
    };
}

pooled_socket!(compio::net::TcpStream);
#[cfg(unix)]
pooled_socket!(compio::net::UnixStream);

/// A socket as a chunk source.
struct SocketSource<S>(S);

impl<S: PooledSocket> ChunkSource for SocketSource<S> {
    fn read(&self) -> ChunkFuture {
        Box::pin(self.0.clone().read_chunk())
    }
}

/// A buffered reader over chunks: the chunk being consumed, and the read
/// for the next one once it is.
pub(crate) struct PooledReader {
    source: Box<dyn ChunkSource>,
    /// The chunk being consumed, and how much of it is.
    chunk: Option<(Chunk, usize)>,
    /// The read in flight, if any.
    reading: Option<ChunkFuture>,
    /// The stream ended: every later read sees no bytes.
    eof: bool,
}

impl PooledReader {
    pub(crate) fn new(source: Box<dyn ChunkSource>) -> Self {
        PooledReader {
            source,
            chunk: None,
            reading: None,
            eof: false,
        }
    }

    /// The bytes ready to read, reading once if none are. Empty means the
    /// stream ended.
    pub(crate) fn poll_fill_buf(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        if self.chunk.is_none() && !self.eof {
            let reading = self.reading.get_or_insert_with(|| self.source.read());
            let read = ready!(reading.as_mut().poll(cx));
            self.reading = None;
            match read? {
                Some(chunk) => self.chunk = Some((chunk, 0)),
                None => self.eof = true,
            }
        }
        Poll::Ready(Ok(match &self.chunk {
            Some((chunk, at)) => &chunk.as_ref()[*at..],
            None => &[],
        }))
    }

    /// Marks `n` of the bytes [`poll_fill_buf`](Self::poll_fill_buf) gave
    /// as read. A chunk read to its end goes back to the pool at once.
    pub(crate) fn consume(&mut self, n: usize) {
        if let Some((chunk, at)) = &mut self.chunk {
            *at += n;
            if *at >= chunk.as_ref().len() {
                self.chunk = None;
            }
        }
    }
}

/// A compio socket as a buffered reader and a writer.
pub(crate) enum SocketIo<S: Splittable> {
    /// Reads into pool buffers. Boxed, so a connection stays small.
    Pooled(Box<PooledIo<S>>),
    /// Reads into a buffer of the connection's own.
    Buffered(Pin<Box<AsyncStream<S>>>),
}

/// The parts of [`SocketIo::Pooled`].
pub(crate) struct PooledIo<S> {
    /// The socket itself, for its descriptor (`TcpStream::into_std`, which
    /// the simulated build and a client-only build don't have).
    #[cfg_attr(any(compio_sim, not(feature = "server")), allow(dead_code))]
    socket: S,
    read: PooledReader,
    write: Pin<Box<AsyncWriteStream<S>>>,
    /// Large writes go here instead, when zero-copy is on.
    zerocopy: Option<ZeroCopyWriter>,
}

impl<S> SocketIo<S>
where
    S: PooledSocket + Splittable<ReadHalf = S, WriteHalf = S>,
{
    /// Wraps `socket`, with pooled reads where the runtime gains from them,
    /// and there `zerocopy` for large writes, if given. (Zero-copy needs
    /// io_uring too: elsewhere it is dropped.)
    pub(crate) fn new(socket: S, zerocopy: Option<ZeroCopyWriter>) -> Self {
        if pooled_reads() {
            SocketIo::Pooled(Box::new(PooledIo {
                read: PooledReader::new(Box::new(SocketSource(socket.clone()))),
                write: Box::pin(AsyncWriteStream::new(socket.clone())),
                zerocopy,
                socket,
            }))
        } else {
            SocketIo::Buffered(Box::pin(AsyncStream::new(socket)))
        }
    }

    /// The socket underneath.
    #[cfg(all(feature = "server", not(compio_sim)))]
    pub(crate) fn socket(&self) -> &S {
        match self {
            SocketIo::Pooled(io) => &io.socket,
            SocketIo::Buffered(stream) => stream.get_ref().0,
        }
    }

    /// Whether reads take pool buffers.
    #[cfg(all(test, not(compio_sim)))]
    pub(crate) fn is_pooled(&self) -> bool {
        matches!(self, SocketIo::Pooled(_))
    }

    /// The bytes ready to read, reading once if none are. Empty means the
    /// peer closed its end.
    pub(crate) fn poll_fill_buf(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        match self {
            SocketIo::Pooled(io) => io.read.poll_fill_buf(cx),
            SocketIo::Buffered(stream) => stream.as_mut().poll_fill_buf(cx),
        }
    }

    /// Marks `n` bytes of the last [`poll_fill_buf`](Self::poll_fill_buf)
    /// as read.
    pub(crate) fn consume(&mut self, n: usize) {
        match self {
            SocketIo::Pooled(io) => io.read.consume(n),
            SocketIo::Buffered(stream) => stream.as_mut().consume(n),
        }
    }

    /// The buffered writer, once a zero-copy send in flight (if any) is
    /// with the kernel, so bytes keep their order.
    fn poll_writer(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Pin<&mut dyn AsyncWrite>>> {
        Poll::Ready(Ok(match self {
            SocketIo::Pooled(io) => {
                if let Some(zerocopy) = &mut io.zerocopy {
                    ready!(zerocopy.poll_sent(cx))?;
                }
                io.write.as_mut()
            }
            SocketIo::Buffered(stream) => stream.as_mut(),
        }))
    }

    pub(crate) fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if let SocketIo::Pooled(io) = self
            && let Some(zerocopy) = &mut io.zerocopy
        {
            ready!(zerocopy.poll_sent(cx))?;
            if zerocopy.takes(data.len()) {
                // What the buffered writer holds goes first.
                ready!(io.write.as_mut().poll_flush(cx))?;
                ready!(zerocopy.poll_room(cx));
                zerocopy.start(data);
                return Poll::Ready(Ok(data.len()));
            }
        }
        ready!(self.poll_writer(cx))?.poll_write(cx, data)
    }

    pub(crate) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_writer(cx))?.poll_flush(cx)
    }

    pub(crate) fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_writer(cx))?.poll_close(cx)
    }
}

impl<S: Splittable> std::fmt::Debug for SocketIo<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            SocketIo::Pooled(_) => "SocketIo::Pooled",
            SocketIo::Buffered(_) => "SocketIo::Buffered",
        })
    }
}

/// Whether connections on this core read into pool buffers: on io_uring
/// whose pool works (kernel 5.19 or later), and under compio-sim. Outside a
/// runtime, no.
fn pooled_reads() -> bool {
    compio::runtime::Runtime::try_with_current(|runtime| {
        #[cfg(not(compio_sim))]
        if runtime.driver_type() != compio::driver::DriverType::IoUring {
            return false;
        }
        runtime.buffer_pool().is_ok()
    })
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::rc::Rc;
    use std::task::Waker;

    use super::*;

    /// Reads that return a script's results in order, each ready at once or
    /// after one pending poll.
    /// What each scripted read returns: bytes, the end, or an error.
    type Reads = VecDeque<io::Result<Option<Vec<u8>>>>;

    #[derive(Clone, Default)]
    struct Script(Rc<RefCell<Reads>>);

    impl ChunkSource for Script {
        fn read(&self) -> ChunkFuture {
            let next = self.0.borrow_mut().pop_front().expect("a scripted read");
            let mut pending_once = true;
            let mut next = Some(next);
            Box::pin(std::future::poll_fn(move |cx| {
                if std::mem::take(&mut pending_once) {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Poll::Ready(next.take().unwrap().map(|bytes| bytes.map(Chunk::Owned)))
            }))
        }
    }

    fn fill(reader: &mut PooledReader) -> io::Result<Vec<u8>> {
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            if let Poll::Ready(bytes) = reader.poll_fill_buf(&mut cx) {
                return bytes.map(<[u8]>::to_vec);
            }
        }
    }

    #[test]
    fn reads_chunks_in_order_and_consumes_in_parts() {
        let script = Script::default();
        script.0.borrow_mut().extend([
            Ok(Some(b"hello".to_vec())),
            Ok(Some(b"!".to_vec())),
            Ok(None),
        ]);
        let mut reader = PooledReader::new(Box::new(script.clone()));
        assert_eq!(fill(&mut reader).unwrap(), b"hello");
        reader.consume(2);
        // No new read while bytes are left.
        assert_eq!(fill(&mut reader).unwrap(), b"llo");
        assert_eq!(script.0.borrow().len(), 2);
        reader.consume(3);
        assert_eq!(fill(&mut reader).unwrap(), b"!");
        reader.consume(1);
        // The end of the stream, for good: no more reads.
        assert_eq!(fill(&mut reader).unwrap(), b"");
        assert_eq!(fill(&mut reader).unwrap(), b"");
        assert!(script.0.borrow().is_empty());
        // Consuming with nothing buffered does nothing.
        reader.consume(5);
    }

    #[test]
    fn errors_pass_through_and_the_next_read_starts_fresh() {
        let script = Script::default();
        script.0.borrow_mut().extend([
            Err(io::ErrorKind::ConnectionReset.into()),
            Ok(Some(b"x".to_vec())),
        ]);
        let mut reader = PooledReader::new(Box::new(script));
        assert_eq!(
            fill(&mut reader).unwrap_err().kind(),
            io::ErrorKind::ConnectionReset
        );
        assert_eq!(fill(&mut reader).unwrap(), b"x");
    }

    #[test]
    fn chunks_read_as_slices() {
        assert_eq!(Chunk::Owned(b"ab".to_vec()).as_ref(), b"ab");
    }

    #[test]
    fn no_pooled_reads_outside_a_runtime() {
        assert!(!pooled_reads());
    }

    /// On the polling driver, connections keep a read buffer of their own,
    /// and bytes go both ways through it.
    #[cfg(all(not(compio_sim), target_os = "linux"))]
    #[test]
    fn the_polling_driver_reads_into_a_buffer_of_its_own() {
        use compio::net::{TcpListener, TcpStream};
        use compio_io::{AsyncReadExt, AsyncWriteExt};

        let mut proactor = compio::driver::ProactorBuilder::new();
        proactor.driver_type(compio::driver::DriverType::Poll);
        let runtime = compio::runtime::Runtime::builder()
            .with_proactor(proactor)
            .build()
            .unwrap();
        runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut client = TcpStream::connect(addr).await.unwrap();
            let (server, _) = listener.accept().await.unwrap();
            let mut io = SocketIo::new(server, None);
            assert!(!io.is_pooled());
            assert!(format!("{io:?}").contains("Buffered"));
            client.write_all(b"ping").await.0.unwrap();
            let got = std::future::poll_fn(|cx| io.poll_fill_buf(cx).map_ok(<[u8]>::to_vec))
                .await
                .unwrap();
            assert_eq!(got, b"ping");
            io.consume(got.len());
            std::future::poll_fn(|cx| io.poll_write(cx, b"pong"))
                .await
                .unwrap();
            std::future::poll_fn(|cx| io.poll_flush(cx)).await.unwrap();
            let (n, reply) = client.read_exact(Vec::with_capacity(4)).await.into();
            n.unwrap();
            assert_eq!(reply, b"pong");
            std::future::poll_fn(|cx| io.poll_close(cx)).await.unwrap();
        });
    }

    /// On a runtime whose pool has one buffer: a read while another holds
    /// it gets a buffer of its own, and the next read after it's back
    /// takes it again. Real sockets, so the real runtime only.
    #[cfg(not(compio_sim))]
    #[test]
    fn falls_back_to_an_own_buffer_when_the_pool_is_empty() {
        use compio::net::{TcpListener, TcpStream};
        use compio_io::AsyncWriteExt;

        let mut proactor = compio::driver::ProactorBuilder::new();
        proactor.buffer_pool_size(std::num::NonZero::new(1).unwrap());
        let runtime = compio::runtime::Runtime::builder()
            .with_proactor(proactor)
            .build()
            .unwrap();
        runtime.block_on(async {
            let io_uring = compio::runtime::Runtime::with_current(|rt| {
                rt.driver_type() == compio::driver::DriverType::IoUring
            });
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut a = TcpStream::connect(addr).await.unwrap();
            let (a_server, _) = listener.accept().await.unwrap();
            let mut b = TcpStream::connect(addr).await.unwrap();
            let (b_server, _) = listener.accept().await.unwrap();
            assert_eq!(SocketIo::new(a_server.clone(), None).is_pooled(), io_uring);

            a.write_all(b"one").await.0.unwrap();
            b.write_all(b"two").await.0.unwrap();
            let one = a_server.clone().read_chunk().await.unwrap().unwrap();
            assert!(matches!(one, Chunk::Pooled(_)));
            assert_eq!(one.as_ref(), b"one");
            // The pool's one buffer is taken: an own buffer.
            let two = b_server.clone().read_chunk().await.unwrap().unwrap();
            assert!(matches!(two, Chunk::Owned(_)));
            assert_eq!(two.as_ref(), b"two");
            drop(one);
            b.write_all(b"three").await.0.unwrap();
            let three = b_server.clone().read_chunk().await.unwrap().unwrap();
            assert!(matches!(three, Chunk::Pooled(_)));
            assert_eq!(three.as_ref(), b"three");
            drop(three);
            // The end of the stream, through the pool and without it.
            drop(a);
            assert!(a_server.clone().read_chunk().await.unwrap().is_none());
            let held = {
                b.write_all(b"x").await.0.unwrap();
                b_server.clone().read_chunk().await.unwrap().unwrap()
            };
            drop(b);
            assert!(b_server.clone().read_chunk().await.unwrap().is_none());
            drop(held);
        });
    }
}
