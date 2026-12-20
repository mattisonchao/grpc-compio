//! Serving on every core: one compio runtime per core (a thread, or a core
//! of the simulated process under compio-sim), each with its own listening
//! socket on the same port (`SO_REUSEPORT`).

use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::thread;

use super::builder::Router;
use super::listener::Listener;
use super::listener::ListenerOptions;
use crate::routing::Core;
use crate::transport::Error;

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
        assert!(cores > 0, "at least one core");
        check_cores(cores)?;
        let mut group = core_group(cores);
        let factory = Arc::new(factory);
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
    /// to clients, calls in flight finish. Returns at once; use
    /// [`join`](Self::join) or [`wait`](Self::wait) to wait.
    pub fn shutdown(&self) {
        self.shutdown.fire();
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
                router.serve_with_listener(listener, shutdown.wait()).await
            },
        )?);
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
        listeners.push(reuse_port_socket(local_addr).map_err(|source| Error::Bind {
            addr: local_addr,
            source,
        })?);
    }
    let udp = crate::transport::http3::reuseport::bind(local_addr, cores).map_err(|source| {
        Error::Bind {
            addr: local_addr,
            source,
        }
    })?;
    let steering = Arc::new(SteeringVotes {
        votes: std::sync::atomic::AtomicUsize::new(0),
        cores,
    });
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
                    steering.vote(&socket);
                }
                let listener = Listener::from_std(listener)?.with_tcp(router.config.tcp);
                router
                    .serve_with_http3_listeners(listener, socket, shutdown.wait())
                    .await
            },
        )?);
    }
    Ok(PerCoreServer {
        local_addr: Some(local_addr),
        shutdown,
        threads,
        finished,
    })
}

/// Attaches the steering program once every core's router has steering on:
/// with a core issuing random connection IDs, the program could send that
/// core's datagrams elsewhere.
#[cfg(feature = "http3")]
#[derive(Debug)]
struct SteeringVotes {
    // Counted across the cores, once each at start.
    votes: std::sync::atomic::AtomicUsize,
    cores: usize,
}

#[cfg(feature = "http3")]
impl SteeringVotes {
    /// Counts the vote of the core that owns `socket`, one of the group's.
    /// The last vote attaches the program through its own socket, since
    /// any socket of a reuseport group attaches it for the whole group (a
    /// duplicated fd would do too, but compio-sim doesn't simulate `dup`,
    /// so `try_clone` there yields no socket: compio-sim#33).
    fn vote(&self, socket: &std::net::UdpSocket) {
        if self.votes.fetch_add(1, Ordering::AcqRel) + 1 == self.cores {
            crate::transport::http3::reuseport::steer(socket);
        }
    }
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
                router.serve_with_listener(listener, shutdown.wait()).await
            },
        )?);
    }
    Ok(PerCoreServer {
        local_addr: None,
        shutdown,
        threads,
        finished,
    })
}

/// The name of core `index`'s thread.
#[cfg(not(compio_sim))]
fn core_name(index: usize) -> String {
    format!("grpc-compio-core-{index}")
}

/// Fails unless `cores` cores can start. Under compio-sim the cores are the
/// calling task's simulated process's, so it must have at least `cores` of
/// them; real builds start threads, so any number can.
fn check_cores(cores: usize) -> Result<(), Error> {
    #[cfg(compio_sim)]
    {
        let have = compio_sim::process::current().map(|process| process.cores());
        if have.is_none_or(|have| have < cores) {
            let here = match have {
                Some(have) => format!("its process has {have}"),
                None => "the caller is in no simulated process".to_owned(),
            };
            return Err(Error::Config(format!(
                "{cores} per-core servers under compio-sim run on the calling process's cores, \
                 and {here}: give it {cores} with compio_sim::process::Builder::cores"
            )));
        }
    }
    #[cfg(not(compio_sim))]
    let _ = cores;
    Ok(())
}

/// Starts core `index`, which runs `serve` and records its result in
/// `done`: on a new thread with its own runtime, or under compio-sim on
/// core `index` of the calling task's simulated process (see
/// [`check_cores`]). Returns the thread, or nothing for a simulated core.
fn spawn_core<S, Fut>(
    index: usize,
    done: Done,
    serve: S,
) -> Result<Option<thread::JoinHandle<()>>, Error>
where
    S: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + 'static,
{
    #[cfg(compio_sim)]
    {
        // Dropped unstarted, `done` counts the core as stopped.
        compio_sim::process::try_spawn_on_core(index, async move { done.record(serve().await) })
            .map_err(|error| Error::Config(format!("core {index} can't start: {error}")))?
            .detach();
        Ok(None)
    }
    #[cfg(not(compio_sim))]
    {
        thread::Builder::new()
            .name(core_name(index))
            .spawn(move || done.record(crate::rt::block_on(serve())))
            .map(Some)
            .map_err(Error::Io)
    }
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
        router.serve_with_listener(listener, shutdown.wait()).await
    })
}

/// A core's bind result, handed to the task waiting in
/// [`PerCoreServer::start`] on another thread or core.
#[derive(Debug, Default)]
struct Bound(Mutex<(Option<io::Result<SocketAddr>>, Option<Waker>)>);

impl Bound {
    fn set(&self, result: io::Result<SocketAddr>) {
        let mut slot = self.0.lock().unwrap_or_else(|e| e.into_inner());
        slot.0 = Some(result);
        if let Some(waker) = slot.1.take() {
            waker.wake();
        }
    }

    async fn wait(&self) -> io::Result<SocketAddr> {
        poll_fn(|cx| {
            let mut slot = self.0.lock().unwrap_or_else(|e| e.into_inner());
            match slot.0.take() {
                Some(result) => Poll::Ready(result),
                None => {
                    slot.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

/// How many cores still run, and the first error a core ended with.
#[derive(Debug)]
struct Finished(Mutex<FinishedState>);

#[derive(Debug)]
struct FinishedState {
    running: usize,
    error: Option<Error>,
    waiters: Vec<Waker>,
}

impl Finished {
    fn new(cores: usize) -> Self {
        Finished(Mutex::new(FinishedState {
            running: cores,
            error: None,
            waiters: Vec::new(),
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FinishedState> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Counts `cores` that never started as stopped.
    fn abandon(&self, cores: usize) {
        let waiters = {
            let mut state = self.lock();
            state.running -= cores;
            if state.running > 0 {
                return;
            }
            std::mem::take(&mut state.waiters)
        };
        for waker in waiters {
            waker.wake();
        }
    }

    fn poll_done(&self, cx: &mut std::task::Context<'_>) -> Poll<()> {
        let mut state = self.lock();
        if state.running == 0 {
            Poll::Ready(())
        } else {
            state.waiters.push(cx.waker().clone());
            Poll::Pending
        }
    }

    fn take_result(&self) -> Result<(), Error> {
        match self.lock().error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// Records how one core ended. Dropped without a result, as when the core
/// panics, it records that.
#[derive(Debug)]
struct Done(Option<Arc<Finished>>);

impl Done {
    fn new(finished: &Arc<Finished>) -> Self {
        Done(Some(finished.clone()))
    }

    fn record(mut self, result: Result<(), Error>) {
        if let Some(finished) = self.0.take() {
            finished.finish(result);
        }
    }
}

impl Drop for Done {
    fn drop(&mut self) {
        if let Some(finished) = self.0.take() {
            finished.finish(Err(Error::Io(io::Error::other("a server core panicked"))));
        }
    }
}

impl Finished {
    /// Counts one core as stopped with `result`.
    fn finish(&self, result: Result<(), Error>) {
        let waiters = {
            let mut state = self.lock();
            if let Err(error) = result
                && state.error.is_none()
            {
                state.error = Some(error);
            }
            state.running -= 1;
            if state.running > 0 {
                return;
            }
            std::mem::take(&mut state.waiters)
        };
        for waker in waiters {
            waker.wake();
        }
    }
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

/// The first TCP listener of `serve_per_core_http3`, whose port the UDP
/// sockets share. With port 0, a port that no TCP or UDP socket holds:
/// the kernel's pick for a TCP listener can be a UDP port another
/// reuseport group holds, which the UDP sockets would join. A plain bind
/// (no `SO_REUSEPORT`, no `SO_REUSEADDR`) gets only a free port, so each
/// candidate is checked that way for both protocols; a few tries cover
/// the rare port the other protocol holds.
#[cfg(feature = "http3")]
fn per_core_http3_first_socket(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    // Under compio-sim, no probe: compio-dst-driver 0.12.6-dst.2 panics when
    // a std socket is made right after another was dropped (it closes the
    // old placeholder while its fd table is borrowed; compio-sim#31). The
    // simulator's pick stands; a taken UDP port still fails the group bind
    // below. Drop the cfg once compio-sim#31 is fixed.
    if addr.port() != 0 || cfg!(compio_sim) {
        return reuse_port_socket(addr);
    }
    let mut last = None;
    for _ in 0..16 {
        let port = crate::transport::http3::reuseport::unshared_port(addr)?;
        let candidate = SocketAddr::new(addr.ip(), port);
        // Dropped before the listener binds: only checks the port is free.
        match std::net::TcpListener::bind(candidate) {
            Ok(_free) => {}
            Err(error) => {
                last = Some(error);
                continue;
            }
        }
        match reuse_port_socket(candidate) {
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => last = Some(error),
            bound => return bound,
        }
    }
    Err(last.unwrap_or_else(|| io::Error::from(io::ErrorKind::AddrInUse)))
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

#[cfg(all(test, feature = "http3"))]
mod tests;
