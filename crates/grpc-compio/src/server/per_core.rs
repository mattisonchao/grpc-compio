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
mod sockets;
mod state;
mod stats;

pub use cpus::CpuPlacement;
use sockets::*;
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

    /// [`start`](Self::start), with the free ports port 0 tries coming from
    /// `probe`. With port 0, a port no socket holds, as
    /// [`serve`](Self::serve) binds: the kernel's own pick can be a port
    /// another process holds, and a later core can lose the port to another
    /// process before it binds. A port lost before every core bound it is
    /// tried again with another, the cores of the failed try stopped
    /// (#195). compio-sim's sockets need no probe.
    async fn start_probing<F>(
        &self,
        addr: SocketAddr,
        factory: Arc<F>,
        probe: &mut dyn FnMut() -> io::Result<u16>,
    ) -> Result<PerCoreServer, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        let cpus = self.plan()?;
        if cfg!(compio_sim) || addr.port() != 0 {
            return Self::start_on(&cpus, addr, factory).await;
        }
        let mut tries = 0;
        loop {
            let port = probe().map_err(|source| Error::Bind { addr, source })?;
            tries += 1;
            let addr = SocketAddr::new(addr.ip(), port);
            match Self::start_on(&cpus, addr, factory.clone()).await {
                // Lost to another process: another port, unless out of tries.
                Err(Error::Bind { source, .. })
                    if source.kind() == io::ErrorKind::AddrInUse && tries < PORT_TRIES => {}
                started => return started,
            }
        }
    }

    /// [`start`](Self::start) on `addr` as it is, with a new group of cores,
    /// core `i` on `cpus[i]`.
    async fn start_on<F>(
        cpus: &[Option<usize>],
        addr: SocketAddr,
        factory: Arc<F>,
    ) -> Result<PerCoreServer, Error>
    where
        F: Fn(Core) -> Router + Send + Sync + 'static,
    {
        let count = cpus.len();
        let cores = new_cores(cpus)?;
        let stats = PerCoreStats::new(cores[0].core_group().clone(), cpus.into());
        let mut cores = cores.into_iter();
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(count));
        let mut threads = Vec::with_capacity(count);
        // The first core first: port 0 picks the port the others share.
        let first = Arc::new(Bound::default());
        threads.extend(start_core(
            0,
            cores.next().expect("a core per index"),
            addr,
            &factory,
            &shutdown,
            &finished,
            first.clone(),
        )?);
        let local_addr = match first.wait().await {
            Ok(local_addr) => local_addr,
            Err(error) => {
                // The first core has stopped; the others never start.
                finished.abandon(count - 1);
                return Err(error);
            }
        };
        let mut server = PerCoreServer {
            local_addr: Some(local_addr),
            stats,
            shutdown,
            threads,
            finished,
        };
        let mut bound = Vec::with_capacity(count - 1);
        for (index, core) in (1..count).zip(cores) {
            let slot = Arc::new(Bound::default());
            match start_core(
                index,
                core,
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
                    server.finished.abandon(count - index - 1);
                    server.shutdown();
                    let _ = server.wait().await;
                    return Err(error);
                }
            }
            bound.push(slot);
        }
        for slot in bound {
            // coverage: unreachable (race: another process takes the port before this core binds it, or pinning fails; start tries another port)
            if let Err(error) = slot.wait().await {
                server.shutdown();
                let _ = server.wait().await;
                return Err(error);
            }
        }
        Ok(server)
    }

    /// The cores, each with its CPU, and the CPUs: checked before anything
    /// binds.
    fn cores(&self) -> Result<(Vec<Core>, PerCoreStats), Error> {
        let cpus = self.plan()?;
        let cores = new_cores(&cpus)?;
        let stats = PerCoreStats::new(cores[0].core_group().clone(), cpus.into());
        Ok((cores, stats))
    }

    /// Each core's CPU, checked before anything binds.
    fn plan(&self) -> Result<Vec<Option<usize>>, Error> {
        if self.cores == 0 {
            return Err(Error::Config(
                "a per-core server needs at least one core".to_owned(),
            ));
        }
        check_cores(self.cores)?;
        cpus::plan(&self.placement, self.cores)
    }
}

/// A new group of cores, core `i` on `cpus[i]`.
fn new_cores(cpus: &[Option<usize>]) -> Result<Vec<Core>, Error> {
    let count = u32::try_from(cpus.len())
        // coverage: unreachable (a plan has a CPU per core, and 2^32 cores can't be planned)
        .map_err(|_| Error::Config(format!("{} cores is too many", cpus.len())))?;
    Ok(Core::group(count)
        .zip(cpus)
        .map(|(core, &cpu)| core.with_cpu(cpu))
        .collect())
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

impl PerCoreServer {
    /// The address every core listens on; `None` for a server started
    /// with [`PerCore::serve_with`], whose listeners the application made.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local_addr
    }

    /// The CPU each core runs on, by core index: `None` for a core the
    /// kernel schedules freely ([`CpuPlacement::Unpinned`], and every core
    /// under `--cfg compio_sim`).
    pub fn cpus(&self) -> &[Option<usize>] {
        self.stats.cpus()
    }

    /// A live view of what each core is doing: its connections and
    /// calls, and the calls handed between cores. It can be kept, and read
    /// from any thread (for metrics), after the server is gone.
    pub fn stats(&self) -> PerCoreStats {
        self.stats.clone()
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

/// `router`, counting its connections and calls on `core` ([`PerCoreServer::stats`]).
fn counted(mut router: Router, core: &Core) -> Router {
    router.routes.core.count_on(core);
    router
}

/// The name of core `index`'s thread.
fn core_name(index: usize) -> String {
    format!("grpc-compio-core-{index}")
}

/// Starts core `index`, which runs `serve` and records its result in
/// `done`: a core of its own (`rt::spawn_core`: a thread on compio, pinned
/// to `cpu` when there is one, or a simulated core under compio-sim).
/// Returns the thread, if it is one. Dropped unstarted, `done` counts the
/// core as stopped; a thread that can't be pinned stops with the error.
fn spawn_core<S, Fut>(
    index: usize,
    cpu: Option<usize>,
    done: Done,
    serve: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    S: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + 'static,
{
    start_pinned(index, cpu, move |pinned| async move {
        done.record(match pinned {
            Ok(()) => serve().await,
            // coverage: unreachable (os: pinning to a CPU the process may run on fails)
            Err(error) => Err(Error::Io(error)),
        });
    })
}

/// `rt::spawn_core` for core `index`, whose thread is pinned to `cpu` (when
/// there is one) before its runtime starts; `start` gets the result.
fn start_pinned<S, Fut>(
    index: usize,
    cpu: Option<usize>,
    start: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    S: FnOnce(io::Result<()>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    rt::spawn_core(index, core_name(index), move || pin(cpu), start)
}

/// Pins the calling thread to `cpu`, if there is one.
fn pin(cpu: Option<usize>) -> io::Result<()> {
    match cpu {
        None => Ok(()),
        #[cfg(all(target_os = "linux", not(compio_sim)))]
        Some(cpu) => cpus::pin_current_thread(cpu),
        #[cfg(not(all(target_os = "linux", not(compio_sim))))]
        Some(cpu) => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("can't pin to CPU {cpu} here"),
        )),
    }
}

/// Starts core `index`, `core`, for [`PerCore::start`]: it is pinned (when
/// placed), binds `addr` with `SO_REUSEPORT` on its own runtime, reports the
/// result to `bound`, and serves. Returns its thread, or nothing for a
/// simulated core.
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
    let done = Done::new(finished);
    start_pinned(index, core.cpu(), move |pinned| async move {
        // coverage: unreachable (os: pinning to a CPU the process may run on fails)
        if let Err(error) = pinned {
            let kind = error.kind();
            bound.set(Err(Error::Io(error)));
            done.record(Err(Error::Io(io::Error::new(
                kind,
                "the core could not be pinned",
            ))));
            return;
        }
        let listener = match Listener::bind(addr, ListenerOptions::new().reuse_port(true)).await {
            Ok(listener) => listener,
            Err(source) => {
                let kind = source.kind();
                bound.set(Err(Error::Bind { addr, source }));
                done.record(Err(Error::Io(io::Error::new(
                    kind,
                    "the core could not bind",
                ))));
                return;
            }
        };
        bound.set(listener.local_addr().map_err(Error::Io));
        let router = counted(factory(core.clone()), &core);
        // The router's TCP options apply to what the listener accepts.
        let listener = listener.with_tcp(router.config.tcp);
        done.record(router.serve_listener(listener, shutdown.wait()).await);
    })
}

#[cfg(all(test, feature = "http3"))]
mod tests;

#[cfg(all(test, not(compio_sim)))]
mod bind_tests;
