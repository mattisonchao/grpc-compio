//! A per-slot listener with socket options.

use std::cell::RefCell;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::Path;
use std::time::Duration;

use futures_core::Stream;

use super::conn::Conn;
use super::incoming::{Accepted, BoxIncoming, ExternalAcceptor};
use super::listen_defaults;
#[cfg(feature = "client")]
use crate::client::Endpoint;
use crate::request::ConnectInfo;
use crate::rt;
use crate::transport::tcp::TcpOptions;

type Configure = Box<dyn FnOnce(&socket2::Socket) -> io::Result<()>>;

/// Options for binding a [`Listener`].
#[derive(Default)]
pub struct ListenerOptions {
    reuse_port: bool,
    configure: Option<Configure>,
    tcp: TcpOptions,
}

impl fmt::Debug for ListenerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListenerOptions")
            .field("reuse_port", &self.reuse_port)
            .field("configure", &self.configure.is_some())
            .field("tcp_nodelay", &self.tcp.nodelay)
            .field("tcp_keepalive", &self.tcp.keepalive)
            .field("tcp_user_timeout", &self.tcp.user_timeout())
            .finish()
    }
}

impl ListenerOptions {
    /// Default options: a plain listening socket.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `SO_REUSEPORT`, so each slot can bind its own socket on the same
    /// port and the kernel spreads connections across them (Linux). Bind the
    /// first slot's socket before the others, so a port that is really in
    /// use still fails.
    pub fn reuse_port(mut self, enabled: bool) -> Self {
        self.reuse_port = enabled;
        self
    }

    /// Sets `TCP_NODELAY` on each accepted connection (on by default): gRPC
    /// sends small frames it wants delivered now, and without it they wait
    /// on delayed ACKs.
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.tcp.nodelay = enabled;
        self
    }

    /// Sets TCP keep-alive on each accepted connection (off by default, as
    /// in tonic and gRPC C++), so the server finds clients that vanished
    /// without a word, a killed node or a network partition, even on idle
    /// connections and without HTTP/2 PINGs.
    ///
    /// `idle` is the time without traffic before the first probe
    /// (`TCP_KEEPIDLE`; whole seconds on most systems); `None` turns
    /// keep-alive off. The interval and retry count, set with
    /// [`tcp_keepalive_interval`](Self::tcp_keepalive_interval) and
    /// [`tcp_keepalive_retries`](Self::tcp_keepalive_retries), keep the
    /// operating system's values when unset.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use grpc_compio::server::ListenerOptions;
    /// // Probe after 15 s idle, every 15 s, and give up after 9 probes, as
    /// // grpc-go's server does.
    /// let options = ListenerOptions::new()
    ///     .tcp_keepalive(Duration::from_secs(15))
    ///     .tcp_keepalive_interval(Duration::from_secs(15))
    ///     .tcp_keepalive_retries(9);
    /// ```
    pub fn tcp_keepalive(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_keepalive_time(idle.into());
        self
    }

    /// The time between TCP keep-alive probes (`TCP_KEEPINTVL`), once
    /// [`tcp_keepalive`](Self::tcp_keepalive) turns it on. `None` keeps the
    /// operating system's value.
    pub fn tcp_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_keepalive_interval(interval.into());
        self
    }

    /// How many unanswered TCP keep-alive probes drop the connection
    /// (`TCP_KEEPCNT`), once [`tcp_keepalive`](Self::tcp_keepalive) turns it
    /// on. `None` keeps the operating system's value.
    pub fn tcp_keepalive_retries(mut self, retries: impl Into<Option<u32>>) -> Self {
        self.tcp.set_keepalive_retries(retries.into());
        self
    }

    /// Sets `TCP_USER_TIMEOUT` on each accepted connection (gRFC A18): how
    /// long data the server sent may go unacknowledged before the kernel
    /// drops the connection, so a client that stopped acknowledging is
    /// found without waiting for keep-alive. Whole milliseconds.
    ///
    /// Unset, the server that serves the listener sets its HTTP/2
    /// keep-alive timeout ([`Server::http2_keepalive_timeout`], 20 s by
    /// default) while its keep-alive PINGs are on
    /// ([`Server::http2_keepalive_interval`], on by default), as gRPC C++
    /// does. `None` leaves the option unset.
    ///
    /// Linux only: elsewhere the setting does nothing.
    ///
    /// [`Server::http2_keepalive_timeout`]: super::Server::http2_keepalive_timeout
    /// [`Server::http2_keepalive_interval`]: super::Server::http2_keepalive_interval
    pub fn tcp_user_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_user_timeout(timeout.into());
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

/// A listening socket on the current slot: TCP, or a Unix domain socket.
#[derive(Debug)]
pub struct Listener {
    inner: Inner,
    /// Set on each TCP connection it accepts.
    tcp: TcpOptions,
}

#[derive(Debug)]
enum Inner {
    Tcp(rt::TcpListener),
    #[cfg(unix)]
    Unix(super::unix::UnixListener),
    /// A socket with no file: an abstract Unix socket, or vsock.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    Socket(rt::UnixListener),
    #[cfg(feature = "client")]
    InProcess(crate::transport::in_process::InProcessListener),
    /// The application's own stream of connections.
    Incoming(IncomingSource),
}

/// A stream of connections, taken one at a time by the slot's driver.
struct IncomingSource(RefCell<BoxIncoming>);

impl fmt::Debug for IncomingSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Incoming")
    }
}

impl Listener {
    /// Binds `addr` with `options`.
    ///
    /// A port that a process killed a moment ago listened on can still be
    /// held for some milliseconds: with io_uring, the kernel closes a dead
    /// process's sockets only once it has torn its ring down. This bind
    /// then fails with `AddrInUse`, where a server that binds its own
    /// address ([`Server::listen`](super::Server::listen)) waits for the
    /// port, up to a second.
    pub async fn bind(addr: SocketAddr, options: ListenerOptions) -> io::Result<Listener> {
        let tcp = options.tcp;
        Ok(Listener {
            inner: Inner::Tcp(Self::bind_one(addr, options).await?),
            tcp,
        })
    }

    async fn bind_one(addr: SocketAddr, options: ListenerOptions) -> io::Result<rt::TcpListener> {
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
        // Before `configure`, which may turn IPv6 only back on.
        listen_defaults::set_dual_stack(&socket, addr);
        if let Some(configure) = options.configure {
            configure(&socket)?;
        }
        socket.bind(&addr.into())?;
        socket.listen(listen_defaults::backlog())?;
        socket.set_nonblocking(true)?;
        rt::TcpListener::from_std(socket.into())
    }

    /// Binds a Unix domain socket at `path`, for clients that dial
    /// `unix:<path>`.
    ///
    /// A socket file left behind by a server that is gone is replaced; a
    /// socket a live server listens on, or a file that is not a socket,
    /// fails with `AddrInUse`. A server killed a moment ago can still look
    /// live for some milliseconds, as its TCP ports can (see
    /// [`bind`](Self::bind)): a bind right after it may need trying again.
    /// The file is removed when the listener is dropped. Calls on these
    /// connections have no [`remote_addr`](crate::Request::remote_addr).
    #[cfg(unix)]
    pub async fn bind_unix(path: impl AsRef<Path>) -> io::Result<Listener> {
        Ok(Listener {
            inner: Inner::Unix(super::unix::UnixListener::bind(path.as_ref()).await?),
            tcp: TcpOptions::default(),
        })
    }

    /// Binds the abstract Unix socket `name` (Linux), for clients that dial
    /// `unix-abstract:<name>`, as gRPC C++ names them.
    ///
    /// An abstract socket has no file: the name, without the leading NUL
    /// the kernel puts in front, is free again once the listener closes. Any
    /// process that can see the network namespace may connect; no file
    /// permissions apply. A name in use fails with `AddrInUse`. Calls on
    /// these connections have no [`remote_addr`](crate::Request::remote_addr).
    /// compio-sim doesn't simulate abstract sockets: there it fails with
    /// `Unsupported`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub async fn bind_unix_abstract(name: impl AsRef<[u8]>) -> io::Result<Listener> {
        Ok(Listener {
            inner: Inner::Socket(rt::UnixListener::bind_abstract(name.as_ref()).await?),
            tcp: TcpOptions::default(),
        })
    }

    /// Binds vsock port `port` for context `cid` (Linux), for clients
    /// (in a virtual machine and its host) that dial `vsock:<cid>:<port>`,
    /// as gRPC C++ names them. `cid` is usually `u32::MAX`
    /// (`VMADDR_CID_ANY`), to take connections on every context of this
    /// machine.
    ///
    /// Fails where the host has no vsock (`AddrNotAvailable`, or the
    /// address family isn't supported). Calls on these connections have no
    /// [`remote_addr`](crate::Request::remote_addr). compio-sim doesn't
    /// simulate vsock: there it fails with `Unsupported`.
    #[cfg(target_os = "linux")]
    pub async fn bind_vsock(cid: u32, port: u32) -> io::Result<Listener> {
        Ok(Listener {
            inner: Inner::Socket(rt::UnixListener::bind_vsock(cid, port).await?),
            tcp: TcpOptions::default(),
        })
    }

    /// An in-process listener, and the endpoint that dials it: a server and
    /// its clients on the same slot, connected without sockets.
    ///
    /// Calls still run over HTTP/2, on in-memory pipes, so they behave as
    /// over TCP (flow control, deadlines, cancellation, graceful shutdown)
    /// but have no [`remote_addr`](crate::Request::remote_addr). Serve the
    /// listener as any other; the endpoint can be configured as any other.
    /// Channels dial only from the thread (slot) that made the listener;
    /// elsewhere, and once the listener is gone, calls fail with
    /// `Unavailable`.
    ///
    /// ```no_run
    /// # use grpc_compio::server::{Listener, Server};
    /// # async fn run<S>(svc: S)
    /// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
    /// let (listener, endpoint) = Listener::in_process();
    /// let router = Server::builder().add_service(svc);
    /// grpc_compio::rt::spawn(router.listener(listener).serve())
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

    /// Serves the connections `incoming` yields: any stream of
    /// [`Accepted`] connections (or of what converts into one, such as a
    /// grpc-compio TCP or Unix stream), as tonic's `serve_with_incoming`
    /// takes. For a vsock or other listener of your own, a tunnel, sockets
    /// passed in by socket activation, or test pipes.
    ///
    /// The server runs TLS (if it has a TLS config) and HTTP/2 on each, as
    /// on its own listener's connections; HTTP/3 needs UDP and is not
    /// served from a stream. Every connection is served on the slot that
    /// serves this listener.
    ///
    /// An error the stream yields is an accept error: one that clears up
    /// by itself (`ConnectionAborted`, `ConnectionReset`, `Interrupted`,
    /// `WouldBlock`, `TimedOut`) pauses accepting for a moment, as for a
    /// socket; any other ends serving with
    /// [`Error::Accept`](crate::transport::Error::Accept). When the stream
    /// ends, the server takes no more connections but keeps serving the
    /// ones it has: it returns when they have all closed, or, after the
    /// shutdown signal, once they have drained.
    ///
    /// ```no_run
    /// # use grpc_compio::server::{Accepted, Listener, Server};
    /// # async fn run<S>(svc: S, pipe: grpc_compio::rt::TcpStream) -> Result<(), grpc_compio::transport::Error>
    /// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
    /// // One connection the application already has; serve it until it closes.
    /// let incoming = futures_util::stream::iter([Ok::<_, std::io::Error>(Accepted::from(pipe))]);
    /// Server::builder()
    ///     .listener(Listener::from_incoming(incoming))
    ///     .add_service(svc)
    ///     .serve()
    ///     .await
    /// # }
    /// ```
    pub fn from_incoming<S, C>(incoming: S) -> Listener
    where
        S: Stream<Item = io::Result<C>> + 'static,
        C: Into<Accepted>,
    {
        Listener {
            inner: Inner::Incoming(IncomingSource(RefCell::new(super::incoming::boxed(
                incoming,
            )))),
            tcp: TcpOptions::default(),
        }
    }

    /// A listener for connections the application accepts itself and hands
    /// over, one at a time, with the [`ExternalAcceptor`] that comes with
    /// it, as gRPC C++'s `AddExternalConnectionAcceptor`. Serve the
    /// listener as any other, on the slot the acceptor is used on.
    ///
    /// ```no_run
    /// # use grpc_compio::server::{Listener, Server};
    /// # async fn run<S>(svc: S, socket: grpc_compio::rt::TcpStream) -> std::io::Result<()>
    /// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
    /// use grpc_compio::server::Accepted;
    ///
    /// let (listener, acceptor) = Listener::external();
    /// let router = Server::builder().add_service(svc);
    /// grpc_compio::rt::spawn(router.listener(listener).serve())
    ///     .detach();
    /// // Later, for each connection accepted elsewhere (`Accepted::from_std`
    /// // takes a `std::net::TcpStream`):
    /// acceptor
    ///     .hand_over(Accepted::from(socket))
    ///     .map_err(|_| std::io::Error::other("the server is gone"))?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn external() -> (Listener, ExternalAcceptor) {
        let (incoming, acceptor) = super::incoming::ExternalIncoming::new();
        (Self::from_incoming(incoming), acceptor)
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
            #[cfg(unix)]
            Inner::Unix(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "a Unix socket listener has no socket address",
            )),
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Inner::Socket(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "an abstract Unix socket or vsock listener has no IP address",
            )),
            #[cfg(feature = "client")]
            Inner::InProcess(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "an in-process listener has no socket address",
            )),
            Inner::Incoming(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "a listener of incoming connections has no socket address",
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
    pub(crate) fn with_tcp(mut self, tcp: TcpOptions) -> Self {
        self.tcp = tcp;
        self
    }

    /// The `TCP_USER_TIMEOUT` of accepted connections when none is set:
    /// the serving server's keep-alive timeout, if its PINGs are on.
    pub(crate) fn with_keepalive_user_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.tcp.set_keepalive_user_timeout(timeout);
        self
    }

    /// Stops a TCP listener taking connections, so that a pending
    /// [`accept`](Self::accept) ends by itself; see
    /// [`rt::TcpListener::stop_accepting`]. Fails for other listeners, and
    /// where that isn't supported: cancel their accept instead.
    pub(crate) fn stop_accepting(&self) -> io::Result<()> {
        match &self.inner {
            Inner::Tcp(listener) => listener.stop_accepting(),
            _ => Err(io::ErrorKind::Unsupported.into()),
        }
    }

    /// Accepts a connection, with the addresses it has; `None` once a
    /// stream of incoming connections has ended.
    pub(crate) async fn accept(&self) -> io::Result<Option<Accepted>> {
        let (stream, peer) = match &self.inner {
            Inner::Tcp(listener) => listener.accept_with(&self.tcp).await?,
            #[cfg(unix)]
            Inner::Unix(listener) => {
                return Ok(Some(Accepted::from(listener.accept().await?)));
            }
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Inner::Socket(listener) => {
                return Ok(Some(Accepted::from(listener.accept().await?)));
            }
            #[cfg(feature = "client")]
            Inner::InProcess(listener) => {
                return Ok(Some(Accepted {
                    conn: Conn::InProcess(listener.accept().await?),
                    info: ConnectInfo::default(),
                    custom: false,
                }));
            }
            Inner::Incoming(incoming) => {
                return poll_fn(|cx| incoming.0.borrow_mut().as_mut().poll_next(cx))
                    .await
                    .transpose();
            }
        };
        let info = ConnectInfo {
            local: Some(stream.local_addr()),
            remote: Some(peer),
            ..ConnectInfo::default()
        };
        Ok(Some(Accepted {
            conn: Conn::Tcp(stream),
            info,
            custom: false,
        }))
    }

    /// Closes the listener: no connection is accepted from now on. The
    /// future finishes the cleanup that has to wait: the removal of a Unix
    /// socket's file. For other listeners it does nothing.
    pub(crate) fn close(self) -> impl Future<Output = ()> + use<> {
        #[cfg(unix)]
        let removal = match self.inner {
            Inner::Unix(listener) => Some(listener.close()),
            _ => None,
        };
        #[cfg(not(unix))]
        drop(self);
        async move {
            #[cfg(unix)]
            if let Some(removal) = removal {
                removal.await;
            }
        }
    }
}
