//! Serving on every core: one compio runtime per core (a thread, or a core
//! of the simulated process under compio-sim), each with its own listening
//! socket on the same port (`SO_REUSEPORT`), optionally pinned to a CPU of
//! its own.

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

mod cpus;
mod server;
mod sockets;
mod spawn;
mod start;
mod state;
mod stats;

pub use cpus::CpuPlacement;
use sockets::*;
use spawn::*;
#[cfg(feature = "http3")]
use state::SteeringVotes;
use state::{Bound, Done, Finished, Shutdown};
pub use stats::{CoreStats, PerCoreStats};

/// Serving on several cores: one thread with its own compio runtime per
/// core, each serving the router a factory builds for its [`Core`], and
/// optionally pinned to a CPU of its own ([`cpu_placement`](Self::cpu_placement)).
///
/// The factory gets each core's [`Core`], for
/// [`Server::core`](crate::server::Server::core) when the server routes
/// calls between its cores. Services are built on their core and never
/// cross threads: only the factory does.
///
/// With `--cfg compio_sim`, the cores are the cores of the simulated
/// process that starts the server, which must have at least as many
/// (`compio_sim::process::Builder::cores`), instead of threads. Wait for
/// them with [`PerCoreServer::wait`], since [`PerCoreServer::join`] would
/// block the simulation.
///
/// ```no_run
/// # use grpc_compio::server::{CpuPlacement, PerCore, Server};
/// # fn run<S>(make: impl Fn() -> S + Send + Sync + 'static) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// let server = PerCore::new(4)
///     .cpu_placement(CpuPlacement::Spread)
///     .serve("[::]:50051".parse().unwrap(), move |_core| {
///         Server::builder().add_service(make())
///     })?;
/// // ... later:
/// server.shutdown();
/// server.join()
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct PerCore {
    cores: usize,
    placement: CpuPlacement,
}

impl PerCore {
    /// Serving on `cores` cores, unpinned. Zero cores fail when the
    /// server starts, with [`Error::Config`].
    pub fn new(cores: usize) -> Self {
        PerCore {
            cores,
            placement: CpuPlacement::default(),
        }
    }

    /// Which CPU each core runs on; [`CpuPlacement::Unpinned`] (the
    /// kernel's choice) by default. A placement that can't be met fails
    /// when the server starts, with [`Error::Config`], before anything
    /// binds; a core whose thread can't be pinned stops with [`Error::Io`]
    /// (from [`PerCore::start`] at once, otherwise from
    /// [`join`](PerCoreServer::join)) instead of running unpinned.
    pub fn cpu_placement(self, placement: CpuPlacement) -> Self {
        PerCore { placement, ..self }
    }

    /// Starts the cores, each serving the router that `factory` builds for
    /// it on `addr`, and returns at once.
    ///
    /// Every core gets its own listening socket with `SO_REUSEPORT`, so the
    /// kernel spreads connections across them (on Linux), and each
    /// connection stays on the core that accepted it. The async form, for a
    /// caller already inside a compio runtime, is [`start`](Self::start).
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for zero cores or a placement that can't be met,
    /// [`Error::Bind`] when the sockets can't bind `addr`, and
    /// [`Error::Io`] when a thread can't start. With `--cfg compio_sim`,
    /// [`Error::Config`] when the caller's simulated process has fewer
    /// cores, before anything binds.
    pub fn serve<F>(self, addr: SocketAddr, factory: F) -> Result<PerCoreServer, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        let (cores, stats) = self.cores()?;
        // Bind every core's socket here, so a port in use fails now and port
        // 0 picks a free port every core shares (#195).
        let sockets =
            reuse_port_sockets(addr, cores.len()).map_err(|source| Error::Bind { addr, source })?;
        let local_addr = sockets[0].local_addr().map_err(Error::Io)?;
        let factory = Arc::new(factory);
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(cores.len()));
        let mut threads = Vec::with_capacity(cores.len());
        for (index, (core, socket)) in cores.into_iter().zip(sockets).enumerate() {
            let factory = factory.clone();
            let shutdown = shutdown.clone();
            threads.extend(spawn_core(
                index,
                core.cpu(),
                Done::new(&finished),
                move || async move {
                    let router = counted(factory(core.clone()), &core);
                    // The sockets are bound before the routers exist; the
                    // router's TCP options apply to what they accept.
                    let listener = Listener::from_std(socket)?.with_tcp(router.config.tcp);
                    router.serve_listener(listener, shutdown.wait()).await
                },
            )?); // coverage: unreachable (os: a socket option fails after the first core's bind succeeded on the same address)
        }
        Ok(PerCoreServer {
            local_addr: Some(local_addr),
            stats,
            shutdown,
            threads,
            finished,
        })
    }

    /// [`serve`](Self::serve) with HTTP/3 too: every core serves h2 on its
    /// TCP socket and HTTP/3 on its UDP socket, both on `addr`'s port, with
    /// the routers `factory` builds (they need a
    /// [`tls_config`](crate::server::Server::tls_config)). h2 responses
    /// advertise HTTP/3 with `alt-svc`.
    ///
    /// On Linux, HTTP/3 connection IDs name the core that issued them and
    /// a classic BPF program on the UDP sockets sends each datagram to that
    /// core (see [`bind_http3_per_core`](crate::server::bind_http3_per_core)),
    /// so an HTTP/3 connection survives its client's address changing, and
    /// a steering client can pick its core. Turn it off with
    /// [`http3_steering(false)`](crate::server::Server::http3_steering) on
    /// the routers; the program is attached only when every core keeps it
    /// on. Steering pays off most with pinned cores, where core `i`'s
    /// socket is read on core `i`'s CPU.
    ///
    /// # Errors
    ///
    /// As [`serve`](Self::serve)'s.
    #[cfg(feature = "http3")]
    pub fn serve_http3<F>(self, addr: SocketAddr, factory: F) -> Result<PerCoreServer, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        let (cores, stats) = self.cores()?;
        let count = cores.len();
        let first =
            per_core_http3_first_socket(addr).map_err(|source| Error::Bind { addr, source })?;
        let local_addr = first.local_addr().map_err(Error::Io)?;
        let mut listeners = vec![first];
        for _ in 1..count {
            // coverage: unreachable (os: a bind fails after the first core's bind succeeded on the same address)
            listeners.push(reuse_port_socket(local_addr).map_err(|source| Error::Bind {
                addr: local_addr,
                source,
            })?);
        }
        // coverage: unreachable (os: a UDP bind fails after the first core's bind succeeded on the same address)
        let udp =
            crate::transport::http3::reuseport::bind(local_addr, count).map_err(|source| {
                Error::Bind {
                    addr: local_addr,
                    source,
                }
            })?;
        let steering = Arc::new(SteeringVotes::new(
            count,
            udp[0].try_clone().map_err(Error::Io)?,
        ));
        let factory = Arc::new(factory);
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(count));
        let mut threads = Vec::with_capacity(count);
        for (index, (core, (listener, socket))) in cores
            .into_iter()
            .zip(listeners.into_iter().zip(udp))
            .enumerate()
        {
            let factory = factory.clone();
            let shutdown = shutdown.clone();
            let steering = steering.clone();
            threads.extend(spawn_core(
                index,
                core.cpu(),
                Done::new(&finished),
                move || async move {
                    let id = core.id();
                    let mut router = counted(factory(core.clone()), &core);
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
            stats,
            shutdown,
            threads,
            finished,
        })
    }

    /// Starts the cores, each serving the router and listener that
    /// `factory` makes for it, on its core: for listeners of your own on
    /// every core, such as [`Listener::from_incoming`] or
    /// [`Listener::external`] (keep the
    /// [`ExternalAcceptor`](crate::server::ExternalAcceptor) on its core,
    /// for example in a task the factory spawns), or Unix sockets.
    ///
    /// A connection is served on the core whose listener yielded it, for
    /// its whole life: the server never moves a connection, so how
    /// connections spread across cores is up to how you feed the
    /// listeners. Calls can still move to the core that owns their route
    /// key with [`route_by`](crate::server::Server::route_by). A factory
    /// that fails stops its core with [`Error::Io`]; the other cores serve
    /// on until [`shutdown`](PerCoreServer::shutdown). The server's
    /// [`local_addr`](PerCoreServer::local_addr) is `None`.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for zero cores or a placement that can't be met,
    /// and [`Error::Io`] when a thread can't start. With
    /// `--cfg compio_sim`, [`Error::Config`] when the caller's simulated
    /// process has fewer cores.
    ///
    /// ```no_run
    /// # use grpc_compio::server::{Listener, PerCore, Server};
    /// # fn run<S>(make: impl Fn() -> S + Send + Sync + 'static) -> Result<(), grpc_compio::transport::Error>
    /// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
    /// let server = PerCore::new(4).serve_with(move |core| {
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
    pub fn serve_with<F, Fut>(self, factory: F) -> Result<PerCoreServer, Error>
    where
        F: Fn(Core) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = io::Result<(Router, Listener)>>,
    {
        let (cores, stats) = self.cores()?;
        let factory = Arc::new(factory);
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(cores.len()));
        let mut threads = Vec::with_capacity(cores.len());
        for (index, core) in cores.into_iter().enumerate() {
            let factory = factory.clone();
            let shutdown = shutdown.clone();
            threads.extend(spawn_core(
                index,
                core.cpu(),
                Done::new(&finished),
                move || async move {
                    let (router, listener) = factory(core.clone()).await.map_err(Error::Io)?;
                    let router = counted(router, &core);
                    router.serve_listener(listener, shutdown.wait()).await
                },
            )?); // coverage: unreachable (os: a core fails to start after the first one's bind succeeded)
        }
        Ok(PerCoreServer {
            local_addr: None,
            stats,
            shutdown,
            threads,
            finished,
        })
    }

    /// Starts the cores as [`serve`](Self::serve) does, but binds each
    /// core's socket on that core, with compio, and returns once every core
    /// is pinned (when placed) and listens. The first core binds `addr`;
    /// the others share its port. This one is for a caller already inside
    /// a compio runtime, which can't block; under `--cfg compio_sim` it is
    /// the only way to start simulated cores on an address.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for zero cores or a placement that can't be met,
    /// [`Error::Bind`] when a core can't bind its socket, and
    /// [`Error::Io`] when a core's thread can't start or be pinned. With
    /// `--cfg compio_sim`, [`Error::Config`] when the caller's simulated
    /// process has fewer cores, before anything binds.
    pub async fn start<F>(self, addr: SocketAddr, factory: F) -> Result<PerCoreServer, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        self.start_probing(addr, Arc::new(factory), &mut || free_tcp_port(addr))
            .await
    }
}

/// Servers running on several cores, started by [`PerCore`].
#[derive(Debug)]
pub struct PerCoreServer {
    /// The shared address; none when the application made the listeners.
    local_addr: Option<SocketAddr>,
    /// Each core's CPU and counters.
    stats: PerCoreStats,
    shutdown: Arc<Shutdown>,
    /// The cores' threads; empty when the cores are simulated.
    threads: Vec<thread::JoinHandle<()>>,
    finished: Arc<Finished>,
}

#[cfg(all(test, feature = "http3"))]
mod tests;

#[cfg(all(test, not(compio_sim)))]
mod bind_tests;
