//! The runtime on compio: tasks, time and TCP for the real world.

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::io::SocketIo;
use super::zerocopy::{TcpSender, ZeroCopyWriter};
use super::{Elapsed, JoinError};
use crate::transport::tcp::TcpOptions;

/// Runs `future` on a fresh compio runtime on this thread, until it ends.
///
/// # Panics
///
/// If the runtime can't start (for example, no io_uring and no polling
/// driver).
pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut proactor = compio::driver::ProactorBuilder::new();
    proactor
        .buffer_pool_size(std::num::NonZero::new(super::io::POOL_BUFFERS).expect("not zero"))
        .buffer_pool_buffer_len(super::io::POOL_BUFFER_LEN);
    match compio::runtime::Runtime::builder()
        .with_proactor(proactor)
        .build()
    {
        Ok(runtime) => runtime.block_on(future),
        Err(error) => panic!("cannot start a compio runtime: {error}"),
    }
}

/// Runs `future` as a task on this core.
///
/// The task is cancelled when the handle is dropped, unless it was
/// [detached](JoinHandle::detach).
pub fn spawn<F: Future + 'static>(future: F) -> JoinHandle<F::Output> {
    JoinHandle {
        task: Some(compio::runtime::spawn(future)),
    }
}

/// Owns a spawned task: await it for its output, drop it to cancel it.
#[derive(Debug)]
#[must_use = "dropping a JoinHandle cancels the task; call detach() to keep it running"]
pub struct JoinHandle<T> {
    /// `None` once the output was taken or the task detached.
    task: Option<compio::runtime::JoinHandle<T>>,
}

impl<T> JoinHandle<T> {
    /// Lets the task run on by itself; its output is dropped.
    pub fn detach(mut self) {
        if let Some(task) = self.task.take() {
            task.detach();
        }
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(task) = self.task.as_mut() else {
            panic!("JoinHandle polled after it completed");
        };
        let output = ready!(Pin::new(task).poll(cx));
        self.task = None;
        Poll::Ready(output.map_err(|error| match error {
            compio::runtime::JoinError::Cancelled => JoinError::Cancelled,
            // Anything else means the task did not finish normally.
            _ => JoinError::Panicked,
        }))
    }
}

/// The time now, on the monotonic clock.
pub fn now() -> Instant {
    Instant::now()
}

/// The wall-clock time now. compio-sim interposes `SystemTime::now` on
/// Linux, so a simulated run sees its own clock.
pub(crate) fn system_time() -> std::time::SystemTime {
    std::time::SystemTime::now()
}

/// A deadline at least this far off means "never" (it is what
/// `Duration::MAX` timeouts become): no timer is armed for it.
const NEVER: Duration = Duration::from_secs(50 * 365 * 24 * 60 * 60);

/// What to arm for `deadline`, seen at `now`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arm {
    /// Nothing: the deadline never comes.
    Never,
    /// A timer for this instant, at most [`LONGEST_TIMER`](crate::util::LONGEST_TIMER) after `now`; the
    /// deadline itself when it is that close.
    Until(Instant),
}

fn arm(now: Instant, deadline: Instant) -> Arm {
    match deadline.checked_duration_since(now) {
        Some(left) if left >= NEVER => Arm::Never,
        Some(left) if left > crate::util::LONGEST_TIMER => {
            Arm::Until(now + crate::util::LONGEST_TIMER)
        }
        _ => Arm::Until(deadline),
    }
}

/// Completes after `duration`; never, for a duration of 50 years or more.
pub async fn sleep(duration: Duration) {
    sleep_until(crate::util::later(now(), duration)).await;
}

/// Completes at `deadline` (at once if it has passed); never, for a
/// deadline 50 years or more off.
pub async fn sleep_until(deadline: Instant) {
    // `grpc.timer`: under compio-sim a fault rule can make the timer late.
    // `sleep` comes here too.
    #[cfg(compio_sim)]
    let deadline = crate::util::later(deadline, super::sim::fault::timer_delay());
    loop {
        match arm(now(), deadline) {
            Arm::Never => std::future::pending::<()>().await,
            Arm::Until(step) => {
                compio::time::sleep_until(step).await;
                if step >= deadline {
                    return;
                }
            }
        }
    }
}

/// `future`'s output, or [`Elapsed`] if `duration` passes first.
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, Elapsed> {
    timeout_at(crate::util::later(now(), duration), future).await
}

/// `future`'s output, or [`Elapsed`] if `deadline` comes first. A deadline
/// 50 years or more off never comes.
pub async fn timeout_at<F: Future>(deadline: Instant, future: F) -> Result<F::Output, Elapsed> {
    // `grpc.timer`, as for `sleep_until`. `timeout` comes here too.
    #[cfg(compio_sim)]
    let deadline = crate::util::later(deadline, super::sim::fault::timer_delay());
    let mut future = std::pin::pin!(future);
    loop {
        match arm(now(), deadline) {
            Arm::Never => return Ok(future.await),
            Arm::Until(step) => match compio::time::timeout_at(step, future.as_mut()).await {
                Ok(output) => return Ok(output),
                Err(_) if step >= deadline => return Err(Elapsed),
                Err(_) => {}
            },
        }
    }
}

/// Gives the other ready tasks a turn before going on.
pub async fn yield_now() {
    YieldOnce(false).await;
}

/// Pending once (asking to be polled again), then ready.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Options set on a TCP socket before it connects or binds, through
/// [`TcpStream::connect_with_socket_options`] and
/// [`TcpListener::bind_with_socket_options`]. Tests use them to shrink the
/// socket buffers, so flow control and back-pressure show after a few
/// kilobytes; compio-sim keeps the sizes on simulated sockets, with the
/// kernel's minimums.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SocketOptions {
    /// `SO_SNDBUF`, in bytes. The kernel doubles it and keeps a minimum.
    pub send_buffer: Option<u32>,
    /// `SO_RCVBUF`, in bytes. The kernel doubles it and keeps a minimum.
    pub recv_buffer: Option<u32>,
}

impl SocketOptions {
    /// A socket for `addr`'s family, with these options set.
    async fn socket_for(self, addr: SocketAddr) -> io::Result<compio::net::TcpSocket> {
        let socket = match addr {
            SocketAddr::V4(_) => compio::net::TcpSocket::new_v4().await?,
            SocketAddr::V6(_) => compio::net::TcpSocket::new_v6().await?,
        };
        if let Some(size) = self.send_buffer {
            socket.set_send_buffer_size(size)?;
        }
        if let Some(size) = self.recv_buffer {
            socket.set_recv_buffer_size(size)?;
        }
        Ok(socket)
    }
}

/// A listening TCP socket on this core.
#[derive(Debug)]
pub struct TcpListener(compio::net::TcpListener);

impl TcpListener {
    /// Stops the listening socket taking connections: a pending accept
    /// ends with an error, and connections waiting in its queue are reset.
    /// Fails where that isn't supported: not on Unix, and at runtime on
    /// macOS and the BSDs, where `shutdown` on a listening socket fails with
    /// `ENOTCONN`. compio-sim simulates `shutdown(2)` on its sockets.
    /// The caller then cancels the accept instead.
    ///
    /// Use it instead of cancelling an accept on Linux: with a completion
    /// driver (io_uring), an accept the kernel completed before the cancel
    /// took effect carries a connection that would never be closed.
    ///
    /// The fallback to cancelling is correct, not a gap to fix: the leak
    /// needs a completion driver. With a readiness driver (polling, kqueue)
    /// the accept call is made only when it can finish at once, so a
    /// cancelled accept never took a connection; the connection stays
    /// queued and is reset when the listener closes.
    #[cfg(feature = "server")]
    pub(crate) fn stop_accepting(&self) -> io::Result<()> {
        #[cfg(unix)]
        return socket2::SockRef::from(&self.0).shutdown(std::net::Shutdown::Read);
        #[cfg(not(unix))]
        return Err(io::ErrorKind::Unsupported.into());
    }

    /// Listens on `addr`.
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        compio::net::TcpListener::bind(addr).await.map(TcpListener)
    }

    /// Listens on `addr`, as [`bind`](Self::bind) does (`SO_REUSEADDR`, a
    /// backlog of 128), with `options` set before the bind. Connections it
    /// accepts take its buffer sizes.
    pub async fn bind_with_socket_options(
        addr: SocketAddr,
        options: SocketOptions,
    ) -> io::Result<Self> {
        let socket = options.socket_for(addr).await?;
        socket.set_reuseaddr(true)?;
        socket.bind(addr).await?;
        socket.listen(128).await.map(TcpListener)
    }

    /// Takes over a listener bound by other means (socket2, with options
    /// such as `SO_REUSEPORT`).
    pub fn from_std(listener: std::net::TcpListener) -> io::Result<Self> {
        compio::net::TcpListener::from_std(listener).map(TcpListener)
    }

    /// Waits for the next connection, with the default TCP options.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        self.accept_with(&TcpOptions::default()).await
    }

    /// Waits for the next connection, and sets `options` on it.
    pub(crate) async fn accept_with(
        &self,
        options: &TcpOptions,
    ) -> io::Result<(TcpStream, SocketAddr)> {
        let (socket, peer) = self.0.accept().await?;
        Ok((TcpStream::wrap(socket, options)?, peer))
    }

    /// Where the listener listens.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

/// What a [`TcpStream`] tells about its socket (gRFC A80): each read from
/// it with its size, the bytes each flush sent, and its closing. Each call
/// gets the socket, to sample it.
pub(crate) trait TcpObserver {
    /// A read from the socket got `n` bytes.
    fn read(&self, n: usize, socket: Socket<'_>);
    /// A flush sent `n` bytes to the socket.
    fn wrote(&self, n: usize, socket: Socket<'_>);
    /// The stream is being dropped, which closes the socket.
    fn closed(&self, socket: Socket<'_>);
}

/// The socket under a [`TcpStream`], as a [`TcpObserver`] sees it.
#[derive(Clone, Copy)]
pub(crate) struct Socket<'a>(#[allow(dead_code)] &'a compio::net::TcpStream);

impl Socket<'_> {
    /// The kernel's `TCP_INFO` for the connection: Linux only.
    #[cfg(all(target_os = "linux", not(compio_sim)))]
    pub(crate) fn tcp_info(self) -> io::Result<super::tcp_info::TcpInfo> {
        use std::os::fd::AsFd;
        super::tcp_info::tcp_info(self.0.as_fd())
    }
}

/// A stream's observer, if any, with a handle on the socket of its own to
/// sample it as the stream closes.
#[derive(Default)]
struct Observed(Option<(std::rc::Rc<dyn TcpObserver>, compio::net::TcpStream)>);

impl Drop for Observed {
    fn drop(&mut self) {
        if let Some((observer, socket)) = &self.0 {
            observer.closed(Socket(socket));
        }
    }
}

impl std::fmt::Debug for Observed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_some() { "Observed" } else { "None" })
    }
}

/// A TCP connection, with the tokio I/O traits h2 works with.
///
/// Reads take a buffer from the runtime's pool when data arrives (on
/// io_uring), or have one of their own (see `rt::io`); either way the
/// caller's buffer is never zeroed first.
#[derive(Debug)]
pub struct TcpStream {
    io: SocketIo<compio::net::TcpStream>,
    local: SocketAddr,
    peer: SocketAddr,
    /// Bytes read from the socket before it got here (on another core),
    /// served before the socket's own.
    replay: Bytes,
    /// The zero-copy threshold it was made with (`TcpOptions::tx_zerocopy`),
    /// kept for a move to another core.
    #[cfg_attr(any(compio_sim, not(feature = "server")), allow(dead_code))]
    tx_zerocopy: Option<usize>,
    /// Told about the socket's I/O, once [`observe`](Self::observe)d.
    observed: Observed,
    /// Bytes of the last read not consumed yet: the next read that finds
    /// none left reads the socket.
    unread: usize,
    /// Bytes written since the last flush.
    unflushed: usize,
}

impl TcpStream {
    fn wrap(socket: compio::net::TcpStream, options: &TcpOptions) -> io::Result<Self> {
        let local = socket.local_addr()?;
        let peer = socket.peer_addr()?;
        // TCP_NODELAY (on by default) and keep-alive. Best effort: a
        // connection is still usable without them.
        if let Err(error) = options.apply(socket2::SockRef::from(&socket)) {
            tracing::debug!(%error, "cannot set TCP options");
        }
        Ok(Self::with_socket(socket, local, peer, options.tx_zerocopy))
    }

    fn with_socket(
        socket: compio::net::TcpStream,
        local: SocketAddr,
        peer: SocketAddr,
        tx_zerocopy: Option<usize>,
    ) -> Self {
        let zerocopy = tx_zerocopy.map(|threshold| {
            ZeroCopyWriter::new(threshold, Box::new(TcpSender::new(socket.clone())))
        });
        TcpStream {
            io: SocketIo::new(socket, zerocopy),
            local,
            peer,
            replay: Bytes::new(),
            tx_zerocopy,
            observed: Observed::default(),
            unread: 0,
            unflushed: 0,
        }
    }

    /// Takes over a connected socket made by other means (accepted by
    /// another listener, inherited, or passed from another process), as it
    /// is: no TCP options are set on it.
    pub fn from_std(stream: std::net::TcpStream) -> io::Result<Self> {
        Self::from_std_with(stream, None)
    }

    /// [`from_std`](Self::from_std), sending writes of at least
    /// `tx_zerocopy` bytes zero-copy: for a connection moved from another
    /// core, which keeps the threshold it had there.
    pub(crate) fn from_std_with(
        stream: std::net::TcpStream,
        tx_zerocopy: Option<usize>,
    ) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        let socket = compio::net::TcpStream::from_std(stream)?;
        let local = socket.local_addr()?;
        let peer = socket.peer_addr()?;
        Ok(Self::with_socket(socket, local, peer, tx_zerocopy))
    }

    /// The zero-copy threshold the connection was made with.
    #[cfg(feature = "server")]
    pub(crate) fn tx_zerocopy(&self) -> Option<usize> {
        self.tx_zerocopy
    }

    /// Opens a connection to `addr`, with the default TCP options.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        Self::connect_with(addr, &TcpOptions::default()).await
    }

    /// Opens a connection to `addr`, with `options` set before it connects
    /// and the default TCP options after.
    pub async fn connect_with_socket_options(
        addr: SocketAddr,
        options: SocketOptions,
    ) -> io::Result<Self> {
        #[cfg(compio_sim)]
        super::sim::fault::io_step(super::sim::fault::Site::ClientConnect).await?;
        let socket = options.socket_for(addr).await?;
        TcpStream::wrap(socket.connect(addr).await?, &TcpOptions::default())
    }

    /// Opens a connection to `addr` with `options`.
    pub(crate) async fn connect_with(addr: SocketAddr, options: &TcpOptions) -> io::Result<Self> {
        // `grpc.client.connect`: under compio-sim a fault rule can fail,
        // delay or stall the dial.
        #[cfg(compio_sim)]
        super::sim::fault::io_step(super::sim::fault::Site::ClientConnect).await?;
        let socket = match options.bind_address(addr) {
            None => compio::net::TcpStream::connect(addr).await?,
            Some(local) => {
                let socket = SocketOptions::default().socket_for(addr).await?;
                socket.bind(local).await?;
                socket.connect(addr).await?
            }
        };
        TcpStream::wrap(socket, options)
    }

    /// The address of this end.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// The address of the other end.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }

    /// Tells `observer` about the socket's reads, flushes and closing from
    /// now on (gRFC A80).
    pub(crate) fn observe(&mut self, observer: std::rc::Rc<dyn TcpObserver>) {
        self.observed = Observed(Some((observer, self.io.socket().clone())));
    }

    /// Notes that a read handed out `len` bytes and `taken` of them were
    /// consumed; `fresh`: the socket was read for them.
    fn note_read(&mut self, fresh: bool, len: usize, taken: usize) {
        self.unread = len - taken.min(len);
        if fresh && let Some((observer, socket)) = &self.observed.0 {
            observer.read(len, Socket(socket));
        }
    }

    /// Looks at the bytes ready to be read, reading once if none are
    /// buffered: `look` gets them and says how many it takes, and only
    /// those are consumed; the rest are read as usual later. An empty slice
    /// means the peer closed its end.
    ///
    /// The bytes are the read buffer itself: nothing is copied.
    #[cfg(feature = "server")]
    pub(crate) fn poll_look<T>(
        &mut self,
        cx: &mut Context<'_>,
        look: impl FnOnce(&[u8]) -> (usize, T),
    ) -> Poll<io::Result<T>> {
        if !self.replay.is_empty() {
            let (taken, out) = look(&self.replay);
            self.replay.advance(taken);
            return Poll::Ready(Ok(out));
        }
        let fresh = self.unread == 0;
        let buffered = ready!(self.io.poll_fill_buf(cx))?;
        let len = buffered.len();
        let (taken, out) = look(buffered);
        self.io.consume(taken);
        self.note_read(fresh && len > 0, len, taken);
        Poll::Ready(Ok(out))
    }

    /// Serves `bytes`, read from this socket before it got here, before
    /// anything the socket delivers, and before any bytes put back earlier.
    #[cfg(feature = "server")]
    pub(crate) fn unread(&mut self, bytes: Bytes) {
        self.replay = match (bytes.is_empty(), self.replay.is_empty()) {
            (true, _) => return,
            (false, true) => bytes,
            (false, false) => [bytes.as_ref(), self.replay.as_ref()].concat().into(),
        };
    }

    /// Takes the socket out of compio, to move it to another core.
    ///
    /// The caller must have consumed every byte it looked at, and have no
    /// read or write in flight: its last look consumed everything, and its
    /// last write was flushed. Bytes still in compio's buffers would be
    /// lost.
    ///
    /// Dropping the compio stream drops its buffers and both of its halves;
    /// [`SharedFd::take`](compio::driver::SharedFd::take) then waits until
    /// no submitted operation holds the descriptor, so nothing compio
    /// started can touch the socket once it is out.
    #[cfg(feature = "server")]
    pub(crate) async fn into_std(self) -> io::Result<std::net::TcpStream> {
        use compio::driver::ToSharedFd;
        if !self.replay.is_empty() {
            return Err(io::Error::other("the stream has bytes put back"));
        }
        let fd = self.io.socket().to_shared_fd();
        drop(self.io);
        let socket = fd
            .take()
            .await
            .ok_or_else(|| io::Error::other("the socket is being taken already"))?;
        Ok(std::net::TcpStream::from(socket))
    }
}

impl AsyncRead for TcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.replay.is_empty() {
            let n = self.replay.len().min(out.remaining());
            out.put_slice(&self.replay[..n]);
            self.replay.advance(n);
            return Poll::Ready(Ok(()));
        }
        let fresh = self.unread == 0;
        let buffered = ready!(self.io.poll_fill_buf(cx))?;
        // Empty means end of stream, which an unchanged `out` reports.
        let len = buffered.len();
        #[cfg_attr(not(compio_sim), allow(unused_mut))]
        let mut n = len.min(out.remaining());
        // `grpc.transport.read`: under compio-sim a fault rule can fail the
        // read or shorten it to one byte.
        #[cfg(compio_sim)]
        match super::sim::fault::io(super::sim::fault::Site::Read) {
            Some(super::sim::fault::IoAct::Fail(error)) => return Poll::Ready(Err(error)),
            Some(super::sim::fault::IoAct::Short) => n = n.min(1),
            None => {}
        }
        out.put_slice(&buffered[..n]);
        self.io.consume(n);
        self.note_read(fresh && len > 0, len, n);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        // `grpc.transport.write`: under compio-sim a fault rule can fail the
        // write or shorten it to one byte.
        #[cfg(compio_sim)]
        let data = match super::sim::fault::io(super::sim::fault::Site::Write) {
            Some(super::sim::fault::IoAct::Fail(error)) => return Poll::Ready(Err(error)),
            Some(super::sim::fault::IoAct::Short) => &data[..data.len().min(1)],
            None => data,
        };
        let written = ready!(self.io.poll_write(cx, data))?;
        self.unflushed += written;
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.io.poll_flush(cx))?;
        let flushed = std::mem::take(&mut self.unflushed);
        if flushed > 0
            && let Some((observer, socket)) = &self.observed.0
        {
            observer.wrote(flushed, Socket(socket));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.poll_close(cx)
    }
}

/// A UDP socket on this core; the simulated machine's on compio-sim.
#[derive(Debug)]
pub struct UdpSocket(compio::net::UdpSocket);

impl UdpSocket {
    /// A socket bound to `addr` (port 0 for any free port).
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        compio::net::UdpSocket::bind(addr).await.map(UdpSocket)
    }

    /// Sends `data` to `to` as one datagram; how many bytes went.
    pub async fn send_to(&self, data: Vec<u8>, to: SocketAddr) -> io::Result<usize> {
        let compio::BufResult(sent, _) = self.0.send_to(data, to).await;
        sent
    }

    /// Waits for the next datagram, keeping at most `max` of its bytes:
    /// the bytes and who sent them.
    pub async fn recv_from(&self, max: usize) -> io::Result<(Vec<u8>, SocketAddr)> {
        let compio::BufResult(received, buffer) = self.0.recv_from(Vec::with_capacity(max)).await;
        let (_, from) = received?;
        Ok((buffer, from))
    }

    /// The address the socket is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

/// The addresses of `host`, each with `port`. The lookup (`getaddrinfo`)
/// runs on compio's blocking pool, not on the core.
pub async fn lookup_host(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    use compio::net::ToSocketAddrsAsync;
    let addrs = (host, port).to_socket_addrs_async().await?;
    Ok(addrs.collect())
}

/// A pseudo-random number for jitter and load balancing; never for
/// anything that must be unpredictable.
///
/// xorshift64* per thread, seeded from the process's random hasher keys.
/// Inside a compio-sim run it is the run's generator, so each draw is in the
/// run's trace.
pub fn random_u64() -> u64 {
    #[cfg(compio_sim)]
    if compio_sim::is_simulation() {
        return compio_sim::rand::u64();
    }
    thread_local! {
        static STATE: Cell<u64> = Cell::new(seed());
    }
    fn seed() -> u64 {
        use std::hash::BuildHasher;
        // Xorshift must not start at zero.
        std::collections::hash_map::RandomState::new().hash_one(0x5eed_u32) | 1
    }
    STATE.with(|state| {
        let mut x = state.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        state.set(x);
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_numbers_vary() {
        let draws: std::collections::HashSet<u64> = (0..1000).map(|_| random_u64()).collect();
        assert_eq!(draws.len(), 1000);
        // Both halves of the range show up.
        assert!(draws.iter().any(|&x| x >> 63 == 1));
        assert!(draws.iter().any(|&x| x >> 63 == 0));
    }

    #[test]
    fn far_deadlines_arm_a_year_at_most_and_never_none() {
        let t0 = Instant::now();
        let year = crate::util::LONGEST_TIMER;
        let soon = t0 + Duration::from_secs(1);
        assert_eq!(arm(t0, soon), Arm::Until(soon));
        assert_eq!(arm(soon, t0), Arm::Until(t0), "a passed deadline");
        assert_eq!(arm(t0, t0 + year), Arm::Until(t0 + year));
        assert_eq!(arm(t0, t0 + 2 * year), Arm::Until(t0 + year));
        assert_eq!(arm(t0, t0 + NEVER), Arm::Never);
        assert_eq!(arm(t0, crate::util::later(t0, Duration::MAX)), Arm::Never);
    }

    // `Duration::MAX` once reached compio's timer, which macOS's kqueue
    // rejects (EINVAL, a panic in compio): no timer is armed for "never",
    // and none longer than a year.
    #[test]
    fn duration_max_sleeps_and_timeouts_never_come() {
        super::super::test(|| async {
            let short = Duration::from_millis(10);
            assert_eq!(timeout(Duration::MAX, async { 7 }).await, Ok(7));
            let never = crate::util::later(now(), Duration::MAX);
            assert_eq!(timeout_at(never, async { 8 }).await, Ok(8));
            assert_eq!(timeout(short, sleep(Duration::MAX)).await, Err(Elapsed));
            assert_eq!(timeout(short, sleep_until(never)).await, Err(Elapsed));
            // Far, but not never: armed a year at a time.
            let two_years = 2 * crate::util::LONGEST_TIMER;
            assert_eq!(timeout(two_years, async { 9 }).await, Ok(9));
            assert_eq!(timeout(short, sleep(two_years)).await, Err(Elapsed));
            assert_eq!(
                timeout(two_years, sleep(short)).await,
                Ok(()),
                "a near sleep inside a far timeout"
            );
        });
    }

    #[test]
    fn yield_now_returns() {
        super::super::test(|| async {
            yield_now().await;
            let started = now();
            sleep(Duration::from_millis(5)).await;
            assert!(now() - started >= Duration::from_millis(5));
            assert_eq!(
                timeout(Duration::from_millis(1), sleep(Duration::from_secs(5))).await,
                Err(Elapsed)
            );
        });
    }
}
