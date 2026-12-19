//! The simulated network: TCP-like byte streams between simulated hosts.
//!
//! Each connection is two one-way pipes. A write is delivered after a
//! seeded latency, in order; a read returns a seeded amount of what has
//! arrived; a writer waits when the receiver holds `socket_buffer` unread
//! bytes. Tests can partition hosts and reset their connections.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{Buf, Bytes};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::executor::{self, Sim};
use super::time::Sleep;

/// How long a connection attempt across a partition waits before it fails.
const PARTITIONED_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// The first port handed out for ephemeral binds and connections.
const FIRST_EPHEMERAL_PORT: u16 = 40_000;

#[derive(Default)]
pub(crate) struct Net {
    listeners: HashMap<SocketAddr, Rc<RefCell<ListenerState>>>,
    next_port: HashMap<IpAddr, u16>,
    partitions: HashSet<(IpAddr, IpAddr)>,
    pub(super) pipes: Vec<Weak<RefCell<Pipe>>>,
    dns: HashMap<String, Vec<IpAddr>>,
    /// Unix socket files, a namespace of their own keyed by path.
    #[cfg(unix)]
    pub(super) unix: HashMap<std::path::PathBuf, super::unix::Entry>,
}

impl Net {
    fn ephemeral_port(&mut self, ip: IpAddr) -> u16 {
        loop {
            let port = self.next_port.entry(ip).or_insert(FIRST_EPHEMERAL_PORT);
            let chosen = *port;
            *port = port.checked_add(1).unwrap_or(FIRST_EPHEMERAL_PORT);
            if !self.listeners.contains_key(&SocketAddr::new(ip, chosen)) {
                return chosen;
            }
        }
    }

    fn partitioned(&self, a: IpAddr, b: IpAddr) -> bool {
        a != b && (self.partitions.contains(&(a, b)) || self.partitions.contains(&(b, a)))
    }

    fn live_pipes(&mut self) -> Vec<Rc<RefCell<Pipe>>> {
        self.pipes.retain(|p| p.strong_count() > 0);
        self.pipes.iter().filter_map(Weak::upgrade).collect()
    }
}

/// Cuts the network between hosts `a` and `b` until [`heal`]: data in flight
/// waits, and new connections time out.
pub fn partition(a: IpAddr, b: IpAddr) {
    executor::with(|sim| {
        sim.net.borrow_mut().partitions.insert((a, b));
    });
}

/// Ends a partition made by [`partition`].
pub fn heal(a: IpAddr, b: IpAddr) {
    executor::with(|sim| {
        let pipes = {
            let mut net = sim.net.borrow_mut();
            net.partitions.remove(&(a, b));
            net.partitions.remove(&(b, a));
            net.live_pipes()
        };
        for pipe in pipes {
            pipe.borrow_mut().wake_all();
        }
    });
}

/// Resets every connection of host `ip`, as a crash or a middlebox would:
/// both ends get `ConnectionReset` on their next read or write.
pub fn reset_host(ip: IpAddr) {
    executor::with(|sim| {
        let pipes = sim.net.borrow_mut().live_pipes();
        for pipe in pipes {
            let mut pipe = pipe.borrow_mut();
            if pipe.src.ip() == ip || pipe.dst.ip() == ip {
                pipe.reset = true;
                pipe.wake_all();
            }
        }
    });
}

/// One direction of a connection.
pub(super) struct Pipe {
    src: SocketAddr,
    dst: SocketAddr,
    /// Bytes in flight or arrived, with the virtual time they arrive at.
    segments: VecDeque<(Duration, Bytes)>,
    /// Bytes in `segments`.
    buffered: usize,
    /// The writer shut down: after the segments, the reader sees EOF.
    closed: bool,
    /// The reader is gone: the writer gets an error.
    reader_gone: bool,
    reset: bool,
    reader: Option<Waker>,
    writer: Option<Waker>,
}

impl Pipe {
    pub(super) fn new(src: SocketAddr, dst: SocketAddr) -> Self {
        Pipe {
            src,
            dst,
            segments: VecDeque::new(),
            buffered: 0,
            closed: false,
            reader_gone: false,
            reset: false,
            reader: None,
            writer: None,
        }
    }

    fn wake_all(&mut self) {
        if let Some(w) = self.reader.take() {
            w.wake();
        }
        if let Some(w) = self.writer.take() {
            w.wake();
        }
    }
}

struct ListenerState {
    backlog: VecDeque<TcpStream>,
    acceptor: Option<Waker>,
}

/// A simulated TCP listener.
pub struct TcpListener {
    addr: SocketAddr,
    state: Rc<RefCell<ListenerState>>,
}

impl std::fmt::Debug for TcpListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpListener")
            .field("addr", &self.addr)
            .finish()
    }
}

impl TcpListener {
    /// Binds to `addr` on the simulated network. An unspecified IP means the
    /// current host; port 0 picks a free port.
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        executor::with(|sim| {
            let mut net = sim.net.borrow_mut();
            let ip = if addr.ip().is_unspecified() {
                sim.current_host()
            } else {
                addr.ip()
            };
            let port = if addr.port() == 0 {
                net.ephemeral_port(ip)
            } else {
                addr.port()
            };
            let addr = SocketAddr::new(ip, port);
            if net.listeners.contains_key(&addr) {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("{addr} is already bound"),
                ));
            }
            let state = Rc::new(RefCell::new(ListenerState {
                backlog: VecDeque::new(),
                acceptor: None,
            }));
            net.listeners.insert(addr, state.clone());
            Ok(TcpListener { addr, state })
        })
    }

    /// Not supported on the simulated network.
    pub fn from_std(_listener: std::net::TcpListener) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "the simulated network has no real sockets",
        ))
    }

    /// Accepts a connection. The simulated network has no socket options, so
    /// `options` change nothing.
    pub(crate) async fn accept_with(
        &self,
        _options: &crate::transport::tcp::TcpOptions,
    ) -> io::Result<(TcpStream, SocketAddr)> {
        self.accept().await
    }

    /// Accepts a connection.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        std::future::poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            match state.backlog.pop_front() {
                Some(stream) => {
                    let peer = stream.peer;
                    Poll::Ready(Ok((stream, peer)))
                }
                None => {
                    state.acceptor = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }

    /// The address this listener is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.addr)
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        let _ = executor::try_with(|sim| {
            let mut net = sim.net.borrow_mut();
            if net
                .listeners
                .get(&self.addr)
                .is_some_and(|s| Rc::ptr_eq(s, &self.state))
            {
                net.listeners.remove(&self.addr);
            }
        });
        // Connections never accepted are refused, as a closed listen socket does.
        let backlog = std::mem::take(&mut self.state.borrow_mut().backlog);
        drop(backlog);
    }
}

/// A simulated TCP connection, with tokio's I/O traits.
pub struct TcpStream {
    local: SocketAddr,
    peer: SocketAddr,
    incoming: Rc<RefCell<Pipe>>,
    outgoing: Rc<RefCell<Pipe>>,
    /// Waits for data in flight to arrive.
    arrival: Option<Pin<Box<Sleep>>>,
    shut_down: bool,
}

impl std::fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpStream")
            .field("local", &self.local)
            .field("peer", &self.peer)
            .finish()
    }
}

impl TcpStream {
    /// Connects to `addr`. The simulated network has no socket options, so
    /// `options` change nothing.
    pub(crate) async fn connect_with(
        addr: SocketAddr,
        _options: &crate::transport::tcp::TcpOptions,
    ) -> io::Result<Self> {
        Self::connect(addr).await
    }

    /// Connects to `addr` on the simulated network, from the current host.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        let (local_ip, latency, partitioned) = executor::with(|sim| {
            let local_ip = sim.current_host();
            let latency = latency(sim);
            let partitioned = sim.net.borrow().partitioned(local_ip, addr.ip());
            (local_ip, latency, partitioned)
        });
        if partitioned {
            super::time::sleep(PARTITIONED_CONNECT_TIMEOUT).await;
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("connection to {addr} timed out (partitioned)"),
            ));
        }
        // The SYN travels before the listener sees the connection.
        super::time::sleep(latency).await;
        let client = executor::with(|sim| {
            let mut net = sim.net.borrow_mut();
            let Some(listener) = net.listeners.get(&addr).cloned() else {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    format!("nothing listens on {addr}"),
                ));
            };
            let local = SocketAddr::new(local_ip, net.ephemeral_port(local_ip));
            let up = Rc::new(RefCell::new(Pipe::new(local, addr)));
            let down = Rc::new(RefCell::new(Pipe::new(addr, local)));
            net.pipes.push(Rc::downgrade(&up));
            net.pipes.push(Rc::downgrade(&down));
            drop(net);
            let server = TcpStream::new(addr, local, up.clone(), down.clone());
            let client = TcpStream::new(local, addr, down, up);
            let mut listener = listener.borrow_mut();
            listener.backlog.push_back(server);
            if let Some(w) = listener.acceptor.take() {
                w.wake();
            }
            Ok(client)
        })?;
        // The SYN-ACK travels back.
        super::time::sleep(latency).await;
        Ok(client)
    }

    pub(super) fn new(
        local: SocketAddr,
        peer: SocketAddr,
        incoming: Rc<RefCell<Pipe>>,
        outgoing: Rc<RefCell<Pipe>>,
    ) -> Self {
        TcpStream {
            local,
            peer,
            incoming,
            outgoing,
            arrival: None,
            shut_down: false,
        }
    }

    /// This end's address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// The other end's address.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }
}

pub(super) fn latency(sim: &Sim) -> Duration {
    let (low, high) = sim.config.latency;
    let nanos = sim
        .rng
        .borrow_mut()
        .between(low.as_nanos() as u64, high.as_nanos() as u64);
    Duration::from_nanos(nanos)
}

fn reset_error() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionReset, "connection reset")
}

impl AsyncRead for TcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        executor::with(|sim| {
            let this = &mut *self;
            let mut pipe = this.incoming.borrow_mut();
            if pipe.reset {
                return Poll::Ready(Err(reset_error()));
            }
            let blocked = sim.net.borrow().partitioned(pipe.src.ip(), pipe.dst.ip());
            let now = sim.clock.get();
            match pipe.segments.front() {
                Some(&(arrives, _)) if !blocked && arrives <= now => {
                    this.arrival = None;
                    let chunk = sim
                        .rng
                        .borrow_mut()
                        .between(1, sim.config.max_read_chunk as u64)
                        as usize;
                    let (_, segment) = pipe.segments.front_mut().expect("checked");
                    let n = segment.len().min(buf.remaining()).min(chunk);
                    buf.put_slice(&segment[..n]);
                    segment.advance(n);
                    if segment.is_empty() {
                        pipe.segments.pop_front();
                    }
                    pipe.buffered -= n;
                    if let Some(w) = pipe.writer.take() {
                        w.wake();
                    }
                    Poll::Ready(Ok(()))
                }
                Some(&(arrives, _)) if !blocked => {
                    // Wait for the data in flight to arrive.
                    pipe.reader = Some(cx.waker().clone());
                    drop(pipe);
                    let deadline = sim.start + arrives;
                    let sleep = this
                        .arrival
                        .get_or_insert_with(|| Box::pin(Sleep::until(deadline)));
                    if sleep.as_mut().poll(cx).is_ready() {
                        this.arrival = None;
                        cx.waker().wake_by_ref();
                    }
                    Poll::Pending
                }
                None if pipe.closed => Poll::Ready(Ok(())),
                _ => {
                    pipe.reader = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        executor::with(|sim| {
            let mut pipe = self.outgoing.borrow_mut();
            if pipe.reset || pipe.reader_gone {
                return Poll::Ready(Err(reset_error()));
            }
            if self.shut_down {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "write after shutdown",
                )));
            }
            if buf.is_empty() {
                return Poll::Ready(Ok(0));
            }
            let room = sim.config.socket_buffer.saturating_sub(pipe.buffered);
            if room == 0 {
                pipe.writer = Some(cx.waker().clone());
                return Poll::Pending;
            }
            let n = buf.len().min(room);
            let last = pipe.segments.back().map(|&(at, _)| at).unwrap_or_default();
            let arrives = (sim.clock.get() + latency(sim)).max(last);
            pipe.segments
                .push_back((arrives, Bytes::copy_from_slice(&buf[..n])));
            pipe.buffered += n;
            if let Some(w) = pipe.reader.take() {
                w.wake();
            }
            Poll::Ready(Ok(n))
        })
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.shut_down = true;
        let mut pipe = self.outgoing.borrow_mut();
        pipe.closed = true;
        if let Some(w) = pipe.reader.take() {
            w.wake();
        }
        Poll::Ready(Ok(()))
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        // Closing: the peer reads EOF after what was sent, and its writes fail.
        let mut out = self.outgoing.borrow_mut();
        out.closed = true;
        out.wake_all();
        drop(out);
        let mut inc = self.incoming.borrow_mut();
        inc.reader_gone = true;
        inc.wake_all();
    }
}

/// Makes `name` resolve to `ips` on the simulated network. `localhost`
/// resolves to 127.0.0.1 without this.
pub fn register_host(name: &str, ips: Vec<IpAddr>) {
    executor::with(|sim| {
        sim.net.borrow_mut().dns.insert(name.to_owned(), ips);
    });
}

/// Looks `host` up on the simulated network.
pub async fn lookup_host(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let ips = executor::with(|sim| sim.net.borrow().dns.get(host).cloned());
    match ips {
        Some(ips) => Ok(ips
            .into_iter()
            .map(|ip| SocketAddr::new(ip, port))
            .collect()),
        None if host == "localhost" => Ok(vec![SocketAddr::new(
            IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            port,
        )]),
        None => Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("no such host {host}"),
        )),
    }
}
