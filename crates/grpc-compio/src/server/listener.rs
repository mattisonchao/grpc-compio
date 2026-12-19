//! A per-core listener with socket options.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::Path;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use super::conn::Conn;
#[cfg(feature = "client")]
use crate::client::Endpoint;
use crate::request::ConnectInfo;
use crate::rt;
use crate::transport::TcpKeepalive;
use crate::transport::tcp::TcpOptions;

/// The backlog of a listening socket: large, as Go's is, so bursts of
/// connections aren't refused while a core is busy.
const BACKLOG: i32 = 4096;

type Configure = Box<dyn FnOnce(&socket2::Socket) -> io::Result<()>>;

/// Options for binding a [`Listener`].
#[derive(Default)]
pub struct ListenerOptions {
    reuse_port: bool,
    core_port: Option<u16>,
    configure: Option<Configure>,
    tcp: TcpOptions,
}

impl fmt::Debug for ListenerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListenerOptions")
            .field("reuse_port", &self.reuse_port)
            .field("core_port", &self.core_port)
            .field("configure", &self.configure.is_some())
            .field("tcp_nodelay", &self.tcp.nodelay)
            .field("tcp_keepalive", &self.tcp.keepalive)
            .finish()
    }
}

impl ListenerOptions {
    /// Default options: a plain listening socket.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `SO_REUSEPORT`, so each core can bind its own socket on the same
    /// port and the kernel spreads connections across them (Linux). Bind the
    /// first core's socket before the others, so a port that is really in
    /// use still fails.
    pub fn reuse_port(mut self, enabled: bool) -> Self {
        self.reuse_port = enabled;
        self
    }

    /// Also listens on `port` (same IP address), for connections meant for
    /// this core alone; 0 picks a free port.
    ///
    /// With `reuse_port`, the kernel picks which core accepts a connection
    /// to the shared port. A connection to a core port always lands on the
    /// core that bound it. A server that serves as a core of a
    /// [`CoreGroup`](crate::routing::CoreGroup) records its core port
    /// there, and its placement service reports it, so a
    /// [`CoreAwareChannel`](crate::client::CoreAwareChannel) can send each
    /// call straight to the core that owns its route key. With one port per
    /// core from a fixed base, pass `base + core`.
    pub fn core_port(mut self, port: u16) -> Self {
        self.core_port = Some(port);
        self
    }

    /// Sets `TCP_NODELAY` on each accepted connection (on by default): gRPC
    /// sends small frames it wants delivered now, and without it they wait
    /// on delayed ACKs.
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.tcp.nodelay = enabled;
        self
    }

    /// Sets TCP keep-alive on each accepted connection (off by default), so
    /// the server finds clients that vanished without a word, a killed node
    /// or a network partition, even on idle connections. See
    /// [`TcpKeepalive`].
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use grpc_compio::transport::{ListenerOptions, TcpKeepalive};
    /// let options = ListenerOptions::new().tcp_keepalive(Some(
    ///     TcpKeepalive::new(Duration::from_secs(15))
    ///         .interval(Duration::from_secs(15))
    ///         .retries(9),
    /// ));
    /// ```
    pub fn tcp_keepalive(mut self, keepalive: Option<TcpKeepalive>) -> Self {
        self.tcp.keepalive = keepalive;
        self
    }

    /// Sets both TCP options at once.
    pub(crate) fn tcp(mut self, tcp: TcpOptions) -> Self {
        self.tcp = tcp;
        self
    }

    /// Runs `f` on the socket before it is bound, to set any other option
    /// (for example `SO_INCOMING_CPU`, or a reuseport BPF program).
    pub fn configure(
        mut self,
        f: impl FnOnce(&socket2::Socket) -> io::Result<()> + 'static,
    ) -> Self {
        self.configure = Some(Box::new(f));
        self
    }
}

/// A listening socket on the current core: TCP, or a Unix domain socket.
#[derive(Debug)]
pub struct Listener {
    inner: Inner,
    /// Set on each TCP connection it accepts.
    tcp: TcpOptions,
}

#[derive(Debug)]
enum Inner {
    Tcp(rt::TcpListener),
    /// A shared port and this core's own port.
    Cored(Box<Cored>),
    #[cfg(unix)]
    Unix(super::unix::UnixListener),
    #[cfg(feature = "client")]
    InProcess(crate::transport::in_process::InProcessListener),
}

impl Listener {
    /// Binds `addr` with `options`.
    pub async fn bind(addr: SocketAddr, options: ListenerOptions) -> io::Result<Listener> {
        let (core_port, tcp) = (options.core_port, options.tcp);
        let shared = Self::bind_one(addr, options).await?;
        let Some(port) = core_port else {
            return Ok(Listener {
                inner: Inner::Tcp(shared),
                tcp,
            });
        };
        let core = Self::bind_one(SocketAddr::new(addr.ip(), port), ListenerOptions::new()).await?;
        Ok(Listener {
            inner: Inner::Cored(Box::new(Cored::new(shared, core, tcp))),
            tcp,
        })
    }

    async fn bind_one(addr: SocketAddr, options: ListenerOptions) -> io::Result<rt::TcpListener> {
        #[cfg(not(grpc_compio_sim))]
        {
            let socket = socket2::Socket::new(
                socket2::Domain::for_address(addr),
                socket2::Type::STREAM,
                Some(socket2::Protocol::TCP),
            )?;
            // Bind a port that still has connections from an earlier listener
            // (established or in TIME_WAIT), as Go and C++ servers do. Not on
            // Windows, where SO_REUSEADDR lets another socket take a port in use.
            #[cfg(not(windows))]
            socket.set_reuse_address(true)?;
            if options.reuse_port {
                socket.set_reuse_port(true)?;
            }
            if let Some(configure) = options.configure {
                configure(&socket)?;
            }
            socket.bind(&addr.into())?;
            socket.listen(BACKLOG)?;
            socket.set_nonblocking(true)?;
            rt::TcpListener::from_std(socket.into())
        }
        #[cfg(grpc_compio_sim)]
        {
            // The simulated network has no socket options.
            let _ = (options, BACKLOG);
            rt::TcpListener::bind(addr).await
        }
    }

    /// Binds a Unix domain socket at `path`, for clients that dial
    /// `unix:<path>`.
    ///
    /// A socket file left behind by a server that is gone is replaced; a
    /// socket a live server listens on, or a file that is not a socket,
    /// fails with `AddrInUse`. The file is removed when the listener is
    /// dropped. Calls on these connections have no
    /// [`remote_addr`](crate::Request::remote_addr).
    #[cfg(unix)]
    pub async fn bind_unix(path: impl AsRef<Path>) -> io::Result<Listener> {
        Ok(Listener {
            inner: Inner::Unix(super::unix::UnixListener::bind(path.as_ref()).await?),
            tcp: TcpOptions::default(),
        })
    }

    /// An in-process listener, and the endpoint that dials it: a server and
    /// its clients on the same core, connected without sockets.
    ///
    /// Calls still run over HTTP/2, on in-memory pipes, so they behave as
    /// over TCP (flow control, deadlines, cancellation, graceful shutdown)
    /// but have no [`remote_addr`](crate::Request::remote_addr). Serve the
    /// listener as any other; the endpoint can be configured as any other.
    /// Channels dial only from the thread (core) that made the listener;
    /// elsewhere, and once the listener is gone, calls fail with
    /// `Unavailable`.
    ///
    /// ```no_run
    /// # use grpc_compio::transport::{Listener, Server};
    /// # async fn run<S>(svc: S)
    /// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
    /// let (listener, endpoint) = Listener::in_process();
    /// let router = Server::builder().add_service(svc);
    /// grpc_compio::rt::spawn(router.serve_with_listener(listener, std::future::pending()))
    ///     .detach();
    /// let channel = endpoint.connect_lazy();
    /// # }
    /// ```
    #[cfg(feature = "client")]
    pub fn in_process() -> (Listener, Endpoint) {
        let listener = crate::transport::in_process::InProcessListener::new();
        let endpoint = Endpoint::in_process(listener.id());
        let listener = Listener {
            inner: Inner::InProcess(listener),
            tcp: TcpOptions::default(),
        };
        (listener, endpoint)
    }

    /// Wraps a listening socket the application built itself.
    pub fn from_std(listener: std::net::TcpListener) -> io::Result<Listener> {
        listener.set_nonblocking(true)?;
        Ok(Listener {
            inner: Inner::Tcp(rt::TcpListener::from_std(listener)?),
            tcp: TcpOptions::default(),
        })
    }

    /// The address this listener is bound to. Fails for a listener without
    /// a socket address, such as a Unix socket's.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match &self.inner {
            Inner::Tcp(listener) => listener.local_addr(),
            Inner::Cored(cored) => cored.shared.local_addr(),
            #[cfg(unix)]
            Inner::Unix(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "a Unix socket listener has no socket address",
            )),
            #[cfg(feature = "client")]
            Inner::InProcess(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "an in-process listener has no socket address",
            )),
        }
    }

    /// The path of a Unix socket listener.
    #[cfg(unix)]
    pub fn local_path(&self) -> Option<&Path> {
        match &self.inner {
            Inner::Unix(listener) => Some(listener.path()),
            _ => None,
        }
    }

    /// Sets the TCP options of the connections it accepts from now on.
    #[cfg(not(grpc_compio_sim))]
    pub(crate) fn with_tcp(mut self, tcp: TcpOptions) -> Self {
        self.tcp = tcp;
        self
    }

    /// The address of this core's own port, when it was bound with
    /// [`ListenerOptions::core_port`].
    pub fn core_addr(&self) -> Option<SocketAddr> {
        match &self.inner {
            Inner::Cored(cored) => cored.core.local_addr().ok(),
            _ => None,
        }
    }

    /// Accepts a connection, with the addresses it has.
    pub(crate) async fn accept(&self) -> io::Result<(Conn, ConnectInfo)> {
        let (stream, peer) = match &self.inner {
            Inner::Tcp(listener) => listener.accept_with(&self.tcp).await?,
            Inner::Cored(cored) => cored.accept().await?,
            #[cfg(unix)]
            Inner::Unix(listener) => {
                return Ok((Conn::Unix(listener.accept().await?), ConnectInfo::default()));
            }
            #[cfg(feature = "client")]
            Inner::InProcess(listener) => {
                return Ok((
                    Conn::InProcess(listener.accept().await?),
                    ConnectInfo::default(),
                ));
            }
        };
        let info = ConnectInfo {
            local: Some(stream.local_addr()),
            remote: Some(peer),
            ..ConnectInfo::default()
        };
        Ok((Conn::Tcp(stream), info))
    }
}

type Accepted = io::Result<(rt::TcpStream, SocketAddr)>;

/// A shared port and a core's own port, each accepted on a task of its own
/// so that neither accept is ever dropped half done (which could lose a
/// connection), feeding one queue.
struct Cored {
    shared: Rc<rt::TcpListener>,
    core: Rc<rt::TcpListener>,
    /// Set on each connection either listener accepts.
    tcp: TcpOptions,
    queue: Rc<AcceptQueue>,
    /// The accept tasks, started by the first accept and stopped with the
    /// listener.
    tasks: RefCell<Vec<rt::JoinHandle<()>>>,
}

#[derive(Default)]
struct AcceptQueue {
    accepted: RefCell<VecDeque<Accepted>>,
    waker: Cell<Option<Waker>>,
}

impl fmt::Debug for Cored {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cored")
            .field("shared", &self.shared.local_addr().ok())
            .field("core", &self.core.local_addr().ok())
            .finish()
    }
}

impl Cored {
    fn new(shared: rt::TcpListener, core: rt::TcpListener, tcp: TcpOptions) -> Self {
        Cored {
            shared: Rc::new(shared),
            core: Rc::new(core),
            tcp,
            queue: Rc::default(),
            tasks: RefCell::new(Vec::new()),
        }
    }

    async fn accept(&self) -> Accepted {
        {
            let mut tasks = self.tasks.borrow_mut();
            if tasks.is_empty() {
                for listener in [&self.shared, &self.core] {
                    let task = accept_into(listener.clone(), self.queue.clone(), self.tcp);
                    tasks.push(rt::spawn(task));
                }
            }
        }
        poll_fn(|cx| match self.queue.accepted.borrow_mut().pop_front() {
            Some(accepted) => Poll::Ready(accepted),
            None => {
                self.queue.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
        .await
    }
}

/// Accepts connections on `listener` into `queue`, until dropped.
async fn accept_into(listener: Rc<rt::TcpListener>, queue: Rc<AcceptQueue>, tcp: TcpOptions) {
    loop {
        let accepted = listener.accept_with(&tcp).await;
        let failed = accepted.is_err();
        queue.accepted.borrow_mut().push_back(accepted);
        if let Some(waker) = queue.waker.take() {
            waker.wake();
        }
        if failed {
            // The server backs off as well; don't spin meanwhile.
            rt::sleep(Duration::from_millis(5)).await;
        }
    }
}
