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
//!   falls back to a buffer of its own for that one read. While reads fill
//!   their buffers (a large message arriving), the next read takes a buffer
//!   of the connection's own, twice as large, up to 64 KiB, so a large
//!   message takes fewer reads. The first short read goes back to the pool.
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

/// The number of buffers in those pools: 1 MiB per slot, the read buffers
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

/// A read's result: the chunk, and whether it filled its buffer (so more
/// bytes are likely waiting).
pub(crate) type Filled = (Chunk, bool);

/// A read in flight: the next chunk, or `None` at the end of the stream.
type ChunkFuture = Pin<Box<dyn Future<Output = io::Result<Option<Filled>>>>>;

/// The largest buffer a connection reads into on its own, while reads keep
/// filling their buffers.
pub(crate) const MAX_READ_LEN: usize = 64 * 1024;

/// The size of the next read after one that filled `len` bytes: twice as
/// large, from a pool buffer's size up to [`MAX_READ_LEN`].
fn grown(len: usize) -> usize {
    len.saturating_mul(2).clamp(POOL_BUFFER_LEN, MAX_READ_LEN)
}

/// Where a [`PooledReader`] gets its chunks: a socket, or a test's script.
pub(crate) trait ChunkSource {
    /// Starts the next read: into `own` if given, else into a pool buffer.
    fn read(&self, own: Option<Vec<u8>>) -> ChunkFuture;
}

/// A compio socket that pooled reads work on.
pub(crate) trait PooledSocket:
    Clone + Unpin + compio_io::AsyncRead + compio_io::AsyncWrite + 'static
{
    /// Reads once into a pool buffer, or into a buffer of its own when the
    /// pool is empty.
    fn read_chunk(
        self,
        own: Option<Vec<u8>>,
    ) -> impl Future<Output = io::Result<Option<Filled>>> + 'static;
}

/// A managed read, falling back to an ordinary one when the pool is empty
/// (io_uring's `ENOBUFS`, or the fallback pool's, both `ResourceBusy`).
macro_rules! pooled_socket {
    ($socket:ty) => {
        impl PooledSocket for $socket {
            async fn read_chunk(self, own: Option<Vec<u8>>) -> io::Result<Option<Filled>> {
                use compio::buf::IoBufMut;
                use compio_io::{AsyncRead, AsyncReadManaged};
                let buffer = match own {
                    Some(buffer) => buffer,
                    None => match (&self).read_managed(0).await {
                        Ok(Some(mut buffer)) if !buffer.is_empty() => {
                            let full = buffer.len() >= buffer.buf_capacity();
                            return Ok(Some((Chunk::Pooled(buffer), full)));
                        }
                        Ok(_) => return Ok(None),
                        Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {
                            Vec::with_capacity(POOL_BUFFER_LEN)
                        }
                        Err(error) => return Err(error),
                    },
                };
                let BufResult(read, buffer) = (&self).read(buffer).await;
                match read? {
                    0 => Ok(None),
                    n => {
                        let full = n >= buffer.capacity();
                        Ok(Some((Chunk::Owned(buffer), full)))
                    }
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
    fn read(&self, own: Option<Vec<u8>>) -> ChunkFuture {
        Box::pin(self.0.clone().read_chunk(own))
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
    /// The size of the buffer of its own the next read takes, while reads
    /// fill their buffers; 0 when it takes a pool buffer.
    own_len: usize,
    /// A consumed buffer of that size, for the next read to reuse.
    spare: Option<Vec<u8>>,
}

impl PooledReader {
    pub(crate) fn new(source: Box<dyn ChunkSource>) -> Self {
        PooledReader {
            source,
            chunk: None,
            reading: None,
            eof: false,
            own_len: 0,
            spare: None,
        }
    }

    /// The bytes ready to read, reading once if none are. Empty means the
    /// stream ended.
    pub(crate) fn poll_fill_buf(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        if self.chunk.is_none() && !self.eof {
            // A spare buffer is always `own_len` long: it is kept only at
            // that length, and taken by the next read.
            let own = (self.reading.is_none() && self.own_len > 0).then(|| {
                self.spare
                    .take()
                    .unwrap_or_else(|| Vec::with_capacity(self.own_len))
            });
            let reading = self.reading.get_or_insert_with(|| self.source.read(own));
            let read = ready!(reading.as_mut().poll(cx));
            self.reading = None;
            match read? {
                Some((chunk, full)) => {
                    // A full buffer means more bytes are likely waiting: the
                    // next read takes a larger buffer of the connection's
                    // own. A short one means the backlog is gone: back to the
                    // pool, so an idle connection holds no read buffer.
                    self.own_len = if full { grown(chunk.as_ref().len()) } else { 0 };
                    self.chunk = Some((chunk, 0));
                }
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
            if *at >= chunk.as_ref().len()
                && let Some((Chunk::Owned(mut buffer), _)) = self.chunk.take()
                && self.own_len > 0
                && buffer.capacity() >= self.own_len
            {
                // Kept for the next read of the same size.
                buffer.clear();
                self.spare = Some(buffer);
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
    pub(crate) fn socket(&self) -> &S {
        match self {
            SocketIo::Pooled(io) => &io.socket,
            SocketIo::Buffered(stream) => stream.get_ref().0, // coverage: platform (only on the polling driver; coverage runs io_uring)
        }
    }

    /// Whether reads take pool buffers.
    #[cfg(test)]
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

/// Whether connections on this slot read into pool buffers: on io_uring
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
mod tests;
