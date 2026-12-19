//! A per-core listener with socket options.

use std::fmt;
use std::io;
use std::net::SocketAddr;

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

/// A listening socket on the current core.
#[derive(Debug)]
pub struct Listener {
    inner: rt::TcpListener,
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
                inner: rt::TcpListener::from_std(socket.into())?,
            })
        }
        #[cfg(grpc_compio_sim)]
        {
            // The simulated network has no socket options.
            let _ = (options, BACKLOG);
            Ok(Listener {
                inner: rt::TcpListener::bind(addr).await?,
            })
        }
    }

    /// Wraps a listening socket the application built itself.
    pub fn from_std(listener: std::net::TcpListener) -> io::Result<Listener> {
        listener.set_nonblocking(true)?;
        Ok(Listener {
            inner: rt::TcpListener::from_std(listener)?,
        })
    }

    /// The address this listener is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    pub(crate) async fn accept(&self) -> io::Result<(rt::TcpStream, SocketAddr)> {
        self.inner.accept().await
    }
}
