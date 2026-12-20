//! Serving on every core: one thread and one compio runtime per core, each
//! with its own listening socket on the same port (`SO_REUSEPORT`).

use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::thread;

use super::builder::Router;
use super::listener::Listener;
use crate::routing::Core;
use crate::transport::Error;

/// Servers running on several cores, started by [`serve_per_core`].
#[derive(Debug)]
pub struct PerCoreServer {
    /// The shared address; none when the application made the listeners.
    local_addr: Option<SocketAddr>,
    shutdown: Arc<Shutdown>,
    threads: Vec<thread::JoinHandle<Result<(), Error>>>,
}

impl PerCoreServer {
    /// The address every core listens on; `None` for a server started
    /// with [`serve_per_core_with`], whose listeners the application made.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local_addr
    }

    /// Starts a graceful shutdown on every core: no new connections, GOAWAY
    /// to clients, calls in flight finish. Returns at once; use
    /// [`join`](Self::join) to wait.
    pub fn shutdown(&self) {
        self.shutdown.fire();
    }

    /// Waits for every core to stop. The first error wins.
    pub fn join(self) -> Result<(), Error> {
        let mut result = Ok(());
        for thread in self.threads {
            let outcome = thread
                .join()
                .unwrap_or_else(|_| Err(Error::Io(io::Error::other("a server core panicked"))));
            if result.is_ok() {
                result = outcome;
            }
        }
        result
    }
}

/// Starts `cores` server threads, each running its own compio runtime and
/// serving the router that `factory` builds for it on `addr`. `factory` gets
/// the thread's [`Core`], for [`Server::core`](crate::server::Server::core)
/// when the server routes calls between its cores.
///
/// Every core gets its own listening socket with `SO_REUSEPORT`, so the
/// kernel spreads connections across them (on Linux), and each connection
/// stays on the core that accepted it. Services are built on their core and
/// never cross threads: only `factory` does.
///
/// ```no_run
/// # use grpc_compio::server::{serve_per_core, Server};
/// # fn run<S>(make: impl Fn() -> S + Send + Sync + 'static) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// let server = serve_per_core(4, "[::]:50051".parse().unwrap(), move |_core| {
///     Server::builder().add_service(make())
/// })?;
/// // ... later:
/// server.shutdown();
/// server.join()
/// # }
/// ```
pub fn serve_per_core<F>(cores: usize, addr: SocketAddr, factory: F) -> Result<PerCoreServer, Error>
where
    F: Fn(Core) -> Router + Send + Sync + 'static,
{
    assert!(cores > 0, "at least one core");
    let mut group = core_group(cores);
    // Bind the first socket here, so a port in use fails now and port 0
    // picks the port every core shares.
    let first = reuse_port_socket(addr).map_err(|source| Error::Bind { addr, source })?;
    let local_addr = first.local_addr().map_err(Error::Io)?;
    let mut sockets = vec![first];
    for _ in 1..cores {
        sockets.push(reuse_port_socket(local_addr).map_err(|source| Error::Bind {
            addr: local_addr,
            source,
        })?);
    }
    let factory = Arc::new(factory);
    let shutdown = Arc::new(Shutdown::default());
    let mut threads = Vec::with_capacity(cores);
    for (index, socket) in sockets.into_iter().enumerate() {
        let factory = factory.clone();
        let shutdown = shutdown.clone();
        let core = group.next().expect("a core per socket");
        let thread = thread::Builder::new()
            .name(format!("grpc-compio-core-{index}"))
            .spawn(move || {
                crate::rt::block_on(async move {
                    let router = factory(core);
                    // The sockets are bound before the routers exist; the
                    // router's TCP options apply to what they accept.
                    let listener = Listener::from_std(socket)?.with_tcp(router.config.tcp);
                    router.serve_with_listener(listener, shutdown.wait()).await
                })
            })
            .map_err(Error::Io)?;
        threads.push(thread);
    }
    Ok(PerCoreServer {
        local_addr: Some(local_addr),
        shutdown,
        threads,
    })
}

/// Starts `cores` server threads, each running its own compio runtime and
/// serving the router and listener that `factory` makes for it, on its
/// core: for listeners of your own on every core, such as
/// [`Listener::from_incoming`] or [`Listener::external`] (keep the
/// [`ExternalAcceptor`](crate::server::ExternalAcceptor) on its core,
/// for example in a task the factory spawns), or Unix sockets.
///
/// A connection is served on the core whose listener yielded it, for its
/// whole life: the server never moves a connection, so how connections
/// spread across cores is up to how you feed the listeners. Calls can
/// still move to the core that owns their route key with
/// [`route_by`](crate::server::Server::route_by). A factory that fails
/// stops its core with [`Error::Io`]; the other cores serve on until
/// [`shutdown`](PerCoreServer::shutdown). The server's
/// [`local_addr`](PerCoreServer::local_addr) is `None`.
///
/// ```no_run
/// # use grpc_compio::server::{serve_per_core_with, Listener, Server};
/// # fn run<S>(make: impl Fn() -> S + Send + Sync + 'static) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// let server = serve_per_core_with(4, move |core| {
///     let router = Server::builder().add_service(make());
///     async move {
///         let path = format!("/run/my-service/core-{}.sock", core.id());
///         Ok((router, Listener::bind_unix(path).await?))
///     }
/// })?;
/// server.shutdown();
/// server.join()
/// # }
/// ```
pub fn serve_per_core_with<F, Fut>(cores: usize, factory: F) -> Result<PerCoreServer, Error>
where
    F: Fn(Core) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = io::Result<(Router, Listener)>>,
{
    assert!(cores > 0, "at least one core");
    let mut group = core_group(cores);
    let factory = Arc::new(factory);
    let shutdown = Arc::new(Shutdown::default());
    let mut threads = Vec::with_capacity(cores);
    for index in 0..cores {
        let factory = factory.clone();
        let shutdown = shutdown.clone();
        let core = group.next().expect("a core per thread");
        let thread = thread::Builder::new()
            .name(format!("grpc-compio-core-{index}"))
            .spawn(move || {
                crate::rt::block_on(async move {
                    let (router, listener) = factory(core).await.map_err(Error::Io)?;
                    router.serve_with_listener(listener, shutdown.wait()).await
                })
            })
            .map_err(Error::Io)?;
        threads.push(thread);
    }
    Ok(PerCoreServer {
        local_addr: None,
        shutdown,
        threads,
    })
}

/// A listening socket with `SO_REUSEADDR` (so it binds a port that still has
/// connections from an earlier listener) and `SO_REUSEPORT`.
fn reuse_port_socket(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

/// A shutdown signal shared by every core's thread.
#[derive(Debug, Default)]
struct Shutdown {
    fired: AtomicBool,
    waiters: Mutex<Vec<Waker>>,
}

impl Shutdown {
    fn fire(&self) {
        self.fired.store(true, Ordering::Release);
        let waiters = std::mem::take(&mut *self.waiters.lock().unwrap_or_else(|e| e.into_inner()));
        for waker in waiters {
            waker.wake();
        }
    }

    async fn wait(self: Arc<Self>) {
        poll_fn(|cx| {
            if self.fired.load(Ordering::Acquire) {
                return Poll::Ready(());
            }
            self.waiters
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(cx.waker().clone());
            // Check again: `fire` may have run between the load and the push.
            if self.fired.load(Ordering::Acquire) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// The cores of a new group of `cores`.
fn core_group(cores: usize) -> impl Iterator<Item = Core> {
    Core::group(u32::try_from(cores).expect("fewer than 2^32 cores"))
}
