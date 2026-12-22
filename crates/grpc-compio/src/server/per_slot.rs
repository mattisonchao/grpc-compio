//! Serving on every slot: one compio runtime per slot (a thread, or a core
//! of the simulated process under compio-sim), each serving the same
//! servers, every server with its own listening socket per slot on one port
//! (`SO_REUSEPORT`), optionally pinned to a CPU of its own.

use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use super::builder::Router;
use super::listener::Listener;
use crate::routing::Slot;
use crate::rt::{self, check_slots};
use crate::transport::Error;

mod cpus;
mod launch;
mod server;
mod slot_body;
pub(super) mod sockets;
mod spawn;
mod start;
mod state;
mod stats;

pub use cpus::SlotPlacement;
pub(super) use cpus::plan;
use sockets::*;
use spawn::*;
pub(super) use start::new_slots;
#[cfg(feature = "http3")]
pub(super) use state::SteeringVotes;
use state::{Done, Finished, Report, Shutdown, SlotEnd};
pub use stats::{PerSlotStats, SlotStats};

/// How long every slot has to get ready by default
/// ([`PerSlot::startup_timeout`]).
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Serving on several slots: one thread with its own compio runtime per
/// slot, each serving the servers a closure returns for its [`Slot`], and
/// optionally pinned to a CPU of its own ([`slot_placement`](Self::slot_placement)).
///
/// The closure runs on each slot's own thread and returns that slot's
/// servers, each with its address ([`Server::listen`](crate::server::Server::listen)):
/// one server, or several on different ports, such as a port for clients
/// and one for the servers' own traffic. Services are built on their slot
/// and never cross threads, so the servers of a slot can share its state
/// in an `Rc` with no locks. `PerSlot` gives every server its slot
/// ([`Server::slot`](crate::server::Server::slot)): a call routed with
/// [`route_by`](crate::server::Server::route_by) to another slot goes to
/// that slot's server on the same port, never to a server on another
/// port. (With one server per slot every slot's server is on the same
/// port anyway; slots you run yourself with one server each, on different
/// ports, hand off across ports as before.)
///
/// With `--cfg compio_sim`, the slots are the cores of the simulated
/// process that starts the server, which must have at least as many
/// (`compio_sim::process::Builder::cores`), instead of threads. Start them
/// with [`start`](Self::start) and wait for them with
/// [`PerSlotServer::wait`], since [`serve`](Self::serve) and
/// [`PerSlotServer::join`] would block the simulation.
///
/// ```no_run
/// # use grpc_compio::server::{SlotPlacement, PerSlot, Server};
/// # fn run<S>(make: impl Fn() -> S + Send + Sync + 'static) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// let addr = "[::]:50051".parse().unwrap();
/// let server = PerSlot::new(4)
///     .slot_placement(SlotPlacement::Spread)
///     .serve(move |_slot| [Server::builder().listen(addr).add_service(make())])?;
/// // ... later:
/// server.shutdown();
/// server.join()
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct PerSlot {
    slots: usize,
    placement: SlotPlacement,
    startup_timeout: Duration,
}

impl PerSlot {
    /// Serving on `slots` slots, unpinned. Zero slots fail when the
    /// server starts, with [`Error::Config`].
    pub fn new(slots: usize) -> Self {
        PerSlot {
            slots,
            placement: SlotPlacement::default(),
            startup_timeout: STARTUP_TIMEOUT,
        }
    }

    /// Which CPU each slot runs on (slot → CPU; not the routing
    /// [`Placement`](crate::routing::Placement), key → slot);
    /// [`SlotPlacement::Unpinned`] (the kernel's choice) by default. A
    /// placement that can't be met fails when the server starts, with
    /// [`Error::Config`], before anything binds; on Linux, a slot whose
    /// thread can't be pinned stops with [`Error::Io`] (from
    /// [`PerSlot::start`] at once, otherwise from
    /// [`join`](PerSlotServer::join)) instead of running unpinned.
    pub fn slot_placement(self, placement: SlotPlacement) -> Self {
        PerSlot { placement, ..self }
    }

    /// How long each slot has to get ready, from the start: to run the
    /// closure and check its servers (default 30 s). Slot 0 runs first and
    /// names the ports: if it isn't ready in time, the start fails with
    /// [`Error::Config`]. Another slot that isn't is given up on: the
    /// start logs it, the others serve without it (it holds no socket, so
    /// no connection lands on it, and a call handed to it ends
    /// `Unavailable` at once), and [`join`](PerSlotServer::join) and
    /// [`wait`](PerSlotServer::wait) return its [`Error::Config`] without
    /// waiting for it. HTTP/3 steering stays off then: datagrams are spread
    /// by the kernel's hash. A closure that never returns can't be stopped:
    /// its thread stays blocked.
    pub fn startup_timeout(self, timeout: Duration) -> Self {
        PerSlot {
            startup_timeout: timeout,
            ..self
        }
    }

    /// Starts the slots, each serving the servers `servers` returns for it,
    /// and returns once every slot is ready. The async form, for a caller
    /// inside a compio runtime or under compio-sim, is
    /// [`start`](Self::start).
    ///
    /// `servers` runs on each slot's own thread, slot 0 first. Each server
    /// it returns needs an address ([`Server::listen`](crate::server::Server::listen)),
    /// and every slot must return the same set of addresses, in any order:
    /// each address is one port, bound on every slot with `SO_REUSEPORT`,
    /// so the kernel spreads its connections across the slots (on Linux),
    /// and each connection stays on the slot that accepted it. Port 0
    /// binds one free port per server, shared by the slots (several servers
    /// on port 0 are told apart by their order, so every slot lists them in
    /// the same order). A server with
    /// [`Server::http3`](crate::server::Server::http3) also serves HTTP/3
    /// on UDP on its port. Nothing serves until every slot is ready.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] before anything serves for zero slots, a
    /// placement that can't be met, a server without an address, two
    /// servers of a slot on one address, slots returning different
    /// addresses, a server given another slot with
    /// [`Server::slot`](crate::server::Server::slot), HTTP/3 without TLS,
    /// or slot 0 not ready within the [startup timeout](Self::startup_timeout);
    /// [`Error::Bind`] when an address can't be bound; [`Error::Io`] when a
    /// thread can't start. Under compio-sim, use [`start`](Self::start).
    pub fn serve<F, S>(self, servers: F) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> S + Send + Sync + 'static,
        S: IntoIterator<Item = Router>,
    {
        #[cfg(compio_sim)]
        {
            let _ = servers;
            Err(Error::Config(
                "under compio-sim, PerSlot::serve would block the simulation: use PerSlot::start"
                    .to_owned(),
            ))
        }
        #[cfg(not(compio_sim))]
        {
            // On a thread of its own, so it works from inside a runtime too.
            thread::Builder::new()
                .name("grpc-compio-per-slot-start".to_owned())
                .spawn(move || rt::block_on(self.start_servers(servers)))
                .map_err(Error::Io)?
                .join()
                .unwrap_or_else(|_| Err(Error::Io(io::Error::other("the start panicked")))) // coverage: unreachable (the start doesn't panic)
        }
    }

    /// Starts the slots as [`serve`](Self::serve) does, from a caller inside
    /// a compio runtime, which can't block: it returns once every slot is
    /// ready. Under `--cfg compio_sim` it is the way to start simulated
    /// cores.
    ///
    /// # Errors
    ///
    /// As [`serve`](Self::serve)'s. With `--cfg compio_sim`,
    /// [`Error::Config`] when the caller's simulated process has fewer
    /// cores, before anything binds.
    pub async fn start<F, S>(self, servers: F) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> S + Send + Sync + 'static,
        S: IntoIterator<Item = Router>,
    {
        self.start_servers(servers).await
    }

    /// Starts the slots, each serving the router and listener that
    /// `factory` makes for it, on its slot: for listeners of your own on
    /// every slot, such as [`Listener::from_incoming`] or
    /// [`Listener::external`] (keep the
    /// [`ExternalAcceptor`](crate::server::ExternalAcceptor) on its slot,
    /// for example in a task the factory spawns), or Unix sockets.
    ///
    /// A connection is served on the slot whose listener yielded it, for
    /// its whole life: the server never moves a connection, so how
    /// connections spread across slots is up to how you feed the
    /// listeners. Calls can still move to the slot that owns their route
    /// key with [`route_by`](crate::server::Server::route_by). A factory
    /// that fails stops its slot with [`Error::Io`]; the other slots serve
    /// on until [`shutdown`](PerSlotServer::shutdown). A factory that is
    /// still running at the shutdown is dropped, and its slot stops. The
    /// server's [`local_addr`](PerSlotServer::local_addr) is `None`.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for zero slots or a placement that can't be met,
    /// and [`Error::Io`] when a thread can't start. With
    /// `--cfg compio_sim`, [`Error::Config`] when the caller's simulated
    /// process has fewer slots.
    ///
    /// ```no_run
    /// # use grpc_compio::server::{Listener, PerSlot, Server};
    /// # fn run<S>(make: impl Fn() -> S + Send + Sync + 'static) -> Result<(), grpc_compio::transport::Error>
    /// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
    /// let server = PerSlot::new(4).serve_with(move |slot| {
    ///     let router = Server::builder().add_service(make());
    ///     async move {
    ///         let path = format!("/run/my-service/slot-{}.sock", slot.id());
    ///         Ok((router, Listener::bind_unix(path).await?))
    ///     }
    /// })?;
    /// server.shutdown();
    /// server.join()
    /// # }
    /// ```
    pub fn serve_with<F, Fut>(self, factory: F) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = io::Result<(Router, Listener)>>,
    {
        let (slots, stats) = self.slots()?;
        let factory = Arc::new(factory);
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(slots.len()));
        let mut threads = Vec::with_capacity(slots.len());
        for (index, slot) in slots.into_iter().enumerate() {
            let factory = factory.clone();
            let shutdown = shutdown.clone();
            threads.extend(spawn_slot(
                index,
                slot.cpu(),
                Done::new(&finished),
                move || async move {
                    // A factory that never finishes must not keep the slot,
                    // and so `join`, from ending at the shutdown (#220).
                    let made = std::pin::pin!(factory(slot.clone()));
                    let stopped = std::pin::pin!(shutdown.clone().wait());
                    let made = first_of(made, stopped).await;
                    let Some(made) = made else {
                        return Ok(());
                    };
                    let (router, listener) = made.map_err(Error::Io)?;
                    let router = counted(router, &slot);
                    router
                        .serve_listener(listener, shutdown.wait(), super::slots::Gate::default())
                        .await
                },
            )?); // coverage: unreachable (os: a slot fails to start after the first one's bind succeeded)
        }
        Ok(PerSlotServer {
            local_addrs: Vec::new(),
            stats,
            shutdown,
            threads,
            finished,
        })
    }
}

/// `made`'s output, or `None` when `stopped` completes first.
async fn first_of<T>(
    mut made: std::pin::Pin<&mut impl Future<Output = T>>,
    mut stopped: std::pin::Pin<&mut impl Future<Output = Option<Duration>>>,
) -> Option<T> {
    poll_fn(|cx| {
        if let std::task::Poll::Ready(made) = made.as_mut().poll(cx) {
            return std::task::Poll::Ready(Some(made));
        }
        stopped.as_mut().poll(cx).map(|_| None)
    })
    .await
}

/// Servers running on several slots, started by [`PerSlot`].
#[derive(Debug)]
pub struct PerSlotServer {
    /// Each server's bound address, in the closure's order; none when the
    /// application made the listeners.
    local_addrs: Vec<SocketAddr>,
    /// Each slot's CPU and counters.
    stats: PerSlotStats,
    shutdown: Arc<Shutdown>,
    /// The slots' threads; empty when the slots are simulated.
    threads: Vec<thread::JoinHandle<()>>,
    finished: Arc<Finished>,
}

#[cfg(all(test, feature = "http3"))]
mod tests;

#[cfg(all(test, not(compio_sim)))]
mod bind_tests;
