//! Serving on every core: one compio runtime per core (a thread, or a core
//! of the simulated process under compio-sim), each with its own listening
//! socket on the same port (`SO_REUSEPORT`).

use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use super::builder::Router;
use super::listener::Listener;
use super::listener::ListenerOptions;
use crate::routing::Core;
use crate::rt::{self, check_cores};
use crate::transport::Error;

mod sockets;
mod state;

use sockets::*;
#[cfg(feature = "http3")]
use state::SteeringVotes;
use state::{Bound, Done, Finished, Shutdown};

/// Servers running on several cores, started by [`serve_per_core`] or
/// [`PerCoreServer::start`].
#[derive(Debug)]
pub struct PerCoreServer {
    /// The shared address; none when the application made the listeners.
    local_addr: Option<SocketAddr>,
    shutdown: Arc<Shutdown>,
    /// The cores' threads; empty when the cores are simulated.
    threads: Vec<thread::JoinHandle<()>>,
    finished: Arc<Finished>,
}

impl PerCoreServer {
    /// Starts `cores` servers, each serving the router that `factory`
    /// builds for its [`Core`] on `addr`, as [`serve_per_core`] does, but
    /// binds each core's socket on that core, with compio, and returns once
    /// every core listens. The first core binds `addr`; the others share
    /// its port. The blocking form is [`serve_per_core`]; this one is for a
    /// caller already inside a compio runtime, which can't block on it.
    ///
    /// With `--cfg compio_sim`, the cores are the cores of the simulated
    /// process that calls `start`, which must have at least `cores` of
    /// them (`compio_sim::process::Builder::cores`), instead of threads.
    ///
    /// # Errors
    ///
    /// [`Error::Bind`] when a core can't bind its socket. With
    /// `--cfg compio_sim`, [`Error::Config`] when the caller's simulated
    /// process has fewer than `cores` cores, before anything binds.
    pub async fn start<F>(cores: usize, addr: SocketAddr, factory: F) -> Result<Self, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        Self::start_probing(cores, addr, Arc::new(factory), &mut || free_tcp_port(addr)).await
    }

    /// [`start`](Self::start), with the free ports port 0 tries coming from
    /// `probe`. With port 0, a port no socket holds, as `serve_per_core`
    /// binds: the kernel's own pick can be a port another process holds,
    /// and a later core can lose the port to another process before it
    /// binds. A port lost before every core bound it is tried again with
    /// another, the cores of the failed try stopped (#195). compio-sim's
    /// sockets need no probe.
    async fn start_probing<F>(
        cores: usize,
        addr: SocketAddr,
        factory: Arc<F>,
        probe: &mut dyn FnMut() -> io::Result<u16>,
    ) -> Result<Self, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        if cfg!(compio_sim) || addr.port() != 0 {
            return Self::start_on(cores, addr, factory).await;
        }
        let mut tries = 0;
        loop {
            let port = probe().map_err(|source| Error::Bind { addr, source })?;
            tries += 1;
            match Self::start_on(cores, SocketAddr::new(addr.ip(), port), factory.clone()).await {
                // Lost to another process: another port, unless out of tries.
                Err(Error::Bind { source, .. })
                    if source.kind() == io::ErrorKind::AddrInUse && tries < PORT_TRIES => {}
                started => return started,
            }
        }
    }

    /// [`start`](Self::start) on `addr` as it is.
    async fn start_on<F>(cores: usize, addr: SocketAddr, factory: Arc<F>) -> Result<Self, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        assert!(cores > 0, "at least one core");
        check_cores(cores)?;
        let mut group = core_group(cores);
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(cores));
        let mut threads = Vec::with_capacity(cores);
        // The first core first: port 0 picks the port the others share.
        let first = Arc::new(Bound::default());
        threads.extend(start_core(
            0,
            group.next().expect("a core per index"),
            addr,
            &factory,
            &shutdown,
            &finished,
            first.clone(),
        )?);
        let local_addr = match first.wait().await {
            Ok(local_addr) => local_addr,
            Err(source) => {
                // The first core has stopped; the others never start.
                finished.abandon(cores - 1);
                return Err(Error::Bind { addr, source });
            }
        };
        let mut server = PerCoreServer {
            local_addr: Some(local_addr),
            shutdown,
            threads,
            finished,
        };
        let mut bound = Vec::with_capacity(cores - 1);
        for index in 1..cores {
            let slot = Arc::new(Bound::default());
            match start_core(
                index,
                group.next().expect("a core per index"),
                local_addr,
                &factory,
                &server.shutdown,
                &server.finished,
                slot.clone(),
            ) {
                Ok(thread) => server.threads.extend(thread),
                // coverage: unreachable (os: the OS refuses to start a thread)
                Err(error) => {
                    // This core counted itself as stopped (its `Done` was
                    // dropped with the thread that never ran); the ones
                    // after it never start. Stop the cores already serving.
                    server.finished.abandon(cores - index - 1);
                    server.shutdown();
                    let _ = server.wait().await;
                    return Err(error);
                }
            }
            bound.push(slot);
        }
        for slot in bound {
            // coverage: unreachable (race: another process takes the port before this core binds it; start tries another)
            if let Err(source) = slot.wait().await {
                server.shutdown();
                let _ = server.wait().await;
                return Err(Error::Bind {
                    addr: local_addr,
                    source,
                });
            }
        }
        Ok(server)
    }

    /// The address every core listens on; `None` for a server started
    /// with [`serve_per_core_with`], whose listeners the application made.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local_addr
    }

    /// Starts a graceful shutdown on every core: no new connections, GOAWAY
    /// to clients, calls in flight finish (within each core's
    /// [`Server::shutdown_grace`](crate::server::Server::shutdown_grace),
    /// when it has one). Returns at once; use
    /// [`join`](Self::join) or [`wait`](Self::wait) to wait.
    pub fn shutdown(&self) {
        self.shutdown.fire(None);
    }

    /// Starts a graceful shutdown on every core, as
    /// [`shutdown`](Self::shutdown) does, but the calls still running
    /// after `grace` are cancelled, whatever each core's
    /// [`Server::shutdown_grace`](crate::server::Server::shutdown_grace)
    /// says: as gRPC C++'s `Server::Shutdown(deadline)`. Only the first
    /// shutdown counts. Returns at once.
    pub fn shutdown_with_grace(&self, grace: Duration) {
        self.shutdown.fire(Some(grace));
    }

    /// Waits for every core to stop, blocking this thread. The async form is
    /// [`wait`](Self::wait). The first error wins.
    ///
    /// # Panics
    ///
    /// With `--cfg compio_sim` when the cores are simulated: blocking the
    /// simulation's thread would stop every core. Use [`wait`](Self::wait).
    pub fn join(self) -> Result<(), Error> {
        assert!(
            !self.threads.is_empty(),
            "grpc-compio: simulated cores can't be joined; use PerCoreServer::wait"
        );
        for thread in self.threads {
            // A core that panicked has recorded it.
            let _ = thread.join();
        }
        self.finished.take_result()
    }

    /// Waits for every core to stop, without blocking the thread: the async
    /// form of [`join`](Self::join), for a caller inside a compio runtime.
    /// The first error wins.
    #[doc(alias = "join")]
    pub async fn wait(self) -> Result<(), Error> {
        poll_fn(|cx| self.finished.poll_done(cx)).await;
        self.finished.take_result()
    }
}

/// Starts `cores` server threads, each running its own compio runtime and
/// serving the router that `factory` builds for it on `addr`. `factory` gets
/// the thread's [`Core`], for [`Server::core`](crate::server::Server::core)
/// when the server routes calls between its cores.
/// The async form, for a caller already inside a compio runtime, is
/// [`PerCoreServer::start`].
///
/// Every core gets its own listening socket with `SO_REUSEPORT`, so the
/// kernel spreads connections across them (on Linux), and each connection
/// stays on the core that accepted it. Services are built on their core and
/// never cross threads: only `factory` does.
///
/// With `--cfg compio_sim`, the cores are the cores of the simulated process
/// that calls it, as for [`PerCoreServer::start`], instead of threads. It
/// still returns at once; wait for the cores with
/// [`wait`](PerCoreServer::wait), since [`join`](PerCoreServer::join)
/// would block the simulation.
///
/// # Errors
///
/// [`Error::Bind`] when the sockets can't bind `addr`, and [`Error::Io`]
/// when a thread can't start. With `--cfg compio_sim`, [`Error::Config`]
/// when the caller's simulated process has fewer than `cores` cores, before
/// anything binds.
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
    check_cores(cores)?;
    let mut group = core_group(cores);
    // Bind every core's socket here, so a port in use fails now and port 0
    // picks a free port every core shares (#195).
    let sockets = reuse_port_sockets(addr, cores).map_err(|source| Error::Bind { addr, source })?;
    let local_addr = sockets[0].local_addr().map_err(Error::Io)?;
    let factory = Arc::new(factory);
    let shutdown = Arc::new(Shutdown::default());
    let finished = Arc::new(Finished::new(cores));
    let mut threads = Vec::with_capacity(cores);
    for (index, socket) in sockets.into_iter().enumerate() {
        let factory = factory.clone();
        let shutdown = shutdown.clone();
        let core = group.next().expect("a core per socket");
        threads.extend(spawn_core(
            index,
            Done::new(&finished),
            move || async move {
                let router = factory(core);
                // The sockets are bound before the routers exist; the
                // router's TCP options apply to what they accept.
                let listener = Listener::from_std(socket)?.with_tcp(router.config.tcp);
                router.serve_listener(listener, shutdown.wait()).await
            },
        )?); // coverage: unreachable (os: a socket option fails after the first core's bind succeeded on the same address)
    }
    Ok(PerCoreServer {
        local_addr: Some(local_addr),
        shutdown,
        threads,
        finished,
    })
}

/// [`serve_per_core`] with HTTP/3 too: every core serves h2 on its TCP socket
/// and HTTP/3 on its UDP socket, both on `addr`'s port, with the routers
/// `factory` builds (they need a
/// [`tls_config`](crate::server::Server::tls_config)). h2 responses
/// advertise HTTP/3 with `alt-svc`.
///
/// On Linux, HTTP/3 connection IDs name the core that issued them and a
/// classic BPF program on the UDP sockets sends each datagram to that core
/// (see [`bind_http3_per_core`](crate::server::bind_http3_per_core)), so an
/// HTTP/3 connection survives its client's address changing, and a steering
/// client can pick its core. Turn it off with
/// [`http3_steering(false)`](crate::server::Server::http3_steering) on the
/// routers; the program is attached only when every core keeps it on.
///
/// With `--cfg compio_sim`, the cores are the simulated process's, and its
/// errors are [`serve_per_core`]'s.
#[cfg(feature = "http3")]
pub fn serve_per_core_http3<F>(
    cores: usize,
    addr: SocketAddr,
    factory: F,
) -> Result<PerCoreServer, Error>
where
    F: Fn(Core) -> Router + Send + Sync + 'static,
{
    assert!(cores > 0, "at least one core");
    check_cores(cores)?;
    let mut group = core_group(cores);
    let first = per_core_http3_first_socket(addr).map_err(|source| Error::Bind { addr, source })?;
    let local_addr = first.local_addr().map_err(Error::Io)?;
    let mut listeners = vec![first];
    for _ in 1..cores {
        // coverage: unreachable (os: a bind fails after the first core's bind succeeded on the same address)
        listeners.push(reuse_port_socket(local_addr).map_err(|source| Error::Bind {
            addr: local_addr,
            source,
        })?);
    }
    // coverage: unreachable (os: a UDP bind fails after the first core's bind succeeded on the same address)
    let udp = crate::transport::http3::reuseport::bind(local_addr, cores).map_err(|source| {
        Error::Bind {
            addr: local_addr,
            source,
        }
    })?;
    let steering = Arc::new(SteeringVotes::new(
        cores,
        udp[0].try_clone().map_err(Error::Io)?,
    ));
    let factory = Arc::new(factory);
    let shutdown = Arc::new(Shutdown::default());
    let finished = Arc::new(Finished::new(cores));
    let mut threads = Vec::with_capacity(cores);
    for (index, (listener, socket)) in listeners.into_iter().zip(udp).enumerate() {
        let factory = factory.clone();
        let shutdown = shutdown.clone();
        let steering = steering.clone();
        let core = group.next().expect("a core per socket");
        threads.extend(spawn_core(
            index,
            Done::new(&finished),
            move || async move {
                let id = core.id();
                let mut router = factory(core);
                router.config.http3_core = Some(id);
                if router.config.http3_steering {
                    steering.vote();
                }
                let listener = Listener::from_std(listener)?.with_tcp(router.config.tcp);
                let socket = super::http3::from_std(socket)?;
                router.serve_h2_h3(listener, socket, shutdown.wait()).await
            },
        )?); // coverage: unreachable (os: a core fails to start after the first one's bind succeeded)
    }
    Ok(PerCoreServer {
        local_addr: Some(local_addr),
        shutdown,
        threads,
        finished,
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
/// With `--cfg compio_sim`, the cores are the simulated process's, as for
/// [`serve_per_core`].
///
/// # Errors
///
/// [`Error::Io`] when a thread can't start. With `--cfg compio_sim`,
/// [`Error::Config`] when the caller's simulated process has fewer than
/// `cores` cores.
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
    check_cores(cores)?;
    let mut group = core_group(cores);
    let factory = Arc::new(factory);
    let shutdown = Arc::new(Shutdown::default());
    let finished = Arc::new(Finished::new(cores));
    let mut threads = Vec::with_capacity(cores);
    for index in 0..cores {
        let factory = factory.clone();
        let shutdown = shutdown.clone();
        let core = group.next().expect("a core per thread");
        threads.extend(spawn_core(
            index,
            Done::new(&finished),
            move || async move {
                let (router, listener) = factory(core).await.map_err(Error::Io)?;
                router.serve_listener(listener, shutdown.wait()).await
            },
        )?); // coverage: unreachable (os: a core fails to start after the first one's bind succeeded)
    }
    Ok(PerCoreServer {
        local_addr: None,
        shutdown,
        threads,
        finished,
    })
}

/// The name of core `index`'s thread.
fn core_name(index: usize) -> String {
    format!("grpc-compio-core-{index}")
}

/// Starts core `index`, which runs `serve` and records its result in
/// `done`: a core of its own (`rt::spawn_core`: a thread on compio, a simulated
/// core under compio-sim). Returns the thread, if it is one. Dropped
/// unstarted, `done` counts the core as stopped.
fn spawn_core<S, Fut>(
    index: usize,
    done: Done,
    serve: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    S: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + 'static,
{
    rt::spawn_core(index, core_name(index), move || async move {
        done.record(serve().await);
    })
}

/// Starts core `index`, `core`, for [`PerCoreServer::start`]: it binds `addr` with
/// `SO_REUSEPORT` on its own runtime, reports the result to `bound`, and
/// serves. Returns its thread, or nothing for a simulated core.
fn start_core<F>(
    index: usize,
    core: Core,
    addr: SocketAddr,
    factory: &Arc<F>,
    shutdown: &Arc<Shutdown>,
    finished: &Arc<Finished>,
    bound: Arc<Bound>,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    F: Fn(Core) -> Router + Send + Sync + 'static,
{
    let (factory, shutdown) = (factory.clone(), shutdown.clone());
    spawn_core(index, Done::new(finished), move || async move {
        let listener = match Listener::bind(addr, ListenerOptions::new().reuse_port(true)).await {
            Ok(listener) => listener,
            Err(error) => {
                let kind = error.kind();
                bound.set(Err(error));
                return Err(Error::Io(io::Error::new(kind, "the core could not bind")));
            }
        };
        bound.set(listener.local_addr());
        let router = factory(core);
        // The router's TCP options apply to what the listener accepts.
        let listener = listener.with_tcp(router.config.tcp);
        router.serve_listener(listener, shutdown.wait()).await
    })
}

/// The cores of a new group of `cores`.
fn core_group(cores: usize) -> impl Iterator<Item = Core> {
    Core::group(u32::try_from(cores).expect("fewer than 2^32 cores"))
}

#[cfg(all(test, feature = "http3"))]
mod tests;

#[cfg(all(test, not(compio_sim)))]
mod bind_tests;
