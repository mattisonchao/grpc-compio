//! A per-core listener with socket options.

use std::fmt;
use std::io;
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::Path;

use super::conn::Conn;
#[cfg(feature = "client")]
use crate::client::Endpoint;
use crate::request::ConnectInfo;
use crate::rt;

/// The backlog of a listening socket: large, as Go's is, so bursts of
/// connections aren't refused while a core is busy.
const BACKLOG: i32 = 4096;

type Configure = Box<dyn FnOnce(&socket2::Socket) -> io::Result<()>>;

/// Options for binding a [`Listener`].
#[derive(Default)]
pub struct ListenerOptions {
    reuse_port: bool,
    configure: Option<Configure>,
}

impl fmt::Debug for ListenerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListenerOptions")
            .field("reuse_port", &self.reuse_port)
            .field("configure", &self.configure.is_some())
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
}

#[derive(Debug)]
enum Inner {
    Tcp(rt::TcpListener),
    #[cfg(unix)]
    Unix(super::unix::UnixListener),
    #[cfg(feature = "client")]
    InProcess(crate::transport::in_process::InProcessListener),
}

impl Listener {
    /// Binds `addr` with `options`.
    pub async fn bind(addr: SocketAddr, options: ListenerOptions) -> io::Result<Listener> {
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
            Ok(Listener {
                inner: Inner::Tcp(rt::TcpListener::from_std(socket.into())?),
            })
        }
        #[cfg(grpc_compio_sim)]
        {
            // The simulated network has no socket options.
            let _ = (options, BACKLOG);
            Ok(Listener {
                inner: Inner::Tcp(rt::TcpListener::bind(addr).await?),
            })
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
        };
        (listener, endpoint)
    }

    /// Wraps a listening socket the application built itself.
    pub fn from_std(listener: std::net::TcpListener) -> io::Result<Listener> {
        listener.set_nonblocking(true)?;
        Ok(Listener {
            inner: Inner::Tcp(rt::TcpListener::from_std(listener)?),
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

    /// Accepts a connection, with the addresses it has.
    pub(crate) async fn accept(&self) -> io::Result<(Conn, ConnectInfo)> {
        match &self.inner {
            Inner::Tcp(listener) => {
                let (stream, peer) = listener.accept().await?;
                let info = ConnectInfo {
                    local: Some(stream.local_addr()),
                    remote: Some(peer),
                };
                Ok((Conn::Tcp(stream), info))
            }
            #[cfg(unix)]
            Inner::Unix(listener) => {
                Ok((Conn::Unix(listener.accept().await?), ConnectInfo::default()))
            }
            #[cfg(feature = "client")]
            Inner::InProcess(listener) => Ok((
                Conn::InProcess(listener.accept().await?),
                ConnectInfo::default(),
            )),
        }
    }
}
