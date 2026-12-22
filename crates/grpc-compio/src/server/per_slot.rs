//! Serving on every slot: one compio runtime per slot (a thread, or a core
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
use crate::routing::Slot;
use crate::rt::{self, check_slots};
use crate::transport::Error;

mod cpus;
mod server;
mod sockets;
mod spawn;
mod start;
mod state;
mod stats;

pub use cpus::SlotPlacement;
use sockets::*;
use spawn::*;
#[cfg(feature = "http3")]
use state::SteeringVotes;
use state::{Bound, Done, Finished, Shutdown};
pub use stats::{PerSlotStats, SlotStats};

/// Serving on several slots: one thread with its own compio runtime per
/// slot, each serving the router a factory builds for its [`Slot`], and
/// optionally pinned to a CPU of its own ([`slot_placement`](Self::slot_placement)).
///
/// The factory gets each slot's [`Slot`], for
/// [`Server::slot`](crate::server::Server::slot) when the server routes
/// calls between its slots. Services are built on their slot and never
/// cross threads: only the factory does.
///
/// With `--cfg compio_sim`, the slots are the cores of the simulated
/// process that starts the server, which must have at least as many
/// (`compio_sim::process::Builder::cores`), instead of threads. Wait for
/// them with [`PerSlotServer::wait`], since [`PerSlotServer::join`] would
/// block the simulation.
///
/// ```no_run
/// # use grpc_compio::server::{SlotPlacement, PerSlot, Server};
/// # fn run<S>(make: impl Fn() -> S + Send + Sync + 'static) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// let server = PerSlot::new(4)
///     .slot_placement(SlotPlacement::Spread)
///     .serve("[::]:50051".parse().unwrap(), move |_slot| {
///         Server::builder().add_service(make())
///     })?;
/// // ... later:
/// server.shutdown();
/// server.join()
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct PerSlot {
    slots: usize,
    placement: SlotPlacement,
}

impl PerSlot {
    /// Serving on `slots` slots, unpinned. Zero slots fail when the
    /// server starts, with [`Error::Config`].
    pub fn new(slots: usize) -> Self {
        PerSlot {
            slots,
            placement: SlotPlacement::default(),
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

    /// Starts the slots, each serving the router that `factory` builds for
    /// it on `addr`, and returns at once.
    ///
    /// Every slot gets its own listening socket with `SO_REUSEPORT`, so the
    /// kernel spreads connections across them (on Linux), and each
    /// connection stays on the slot that accepted it. The async form, for a
    /// caller already inside a compio runtime, is [`start`](Self::start).
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for zero slots or a placement that can't be met,
    /// [`Error::Bind`] when the sockets can't bind `addr`, and
    /// [`Error::Io`] when a thread can't start. With `--cfg compio_sim`,
    /// [`Error::Config`] when the caller's simulated process has fewer
    /// cores, before anything binds.
    pub fn serve<F>(self, addr: SocketAddr, factory: F) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> Router + Send + Sync + 'static,
    {
        let (slots, stats) = self.slots()?;
        // Bind every slot's socket here, so a port in use fails now and port
        // 0 picks a free port every slot shares (#195).
        let sockets =
            reuse_port_sockets(addr, slots.len()).map_err(|source| Error::Bind { addr, source })?;
        let local_addr = sockets[0].local_addr().map_err(Error::Io)?;
        let factory = Arc::new(factory);
        let shutdown = Arc::new(Shutdown::default());
        let finished = Arc::new(Finished::new(slots.len()));
        let mut threads = Vec::with_capacity(slots.len());
        for (index, (slot, socket)) in slots.into_iter().zip(sockets).enumerate() {
            let factory = factory.clone();
            let shutdown = shutdown.clone();
            threads.extend(spawn_slot(
                index,
                slot.cpu(),
                Done::new(&finished),
                move || async move {
                    let router = counted(factory(slot.clone()), &slot);
                    // The sockets are bound before the routers exist; the
                    // router's TCP options apply to what they accept.
                    let listener = Listener::from_std(socket)?.with_tcp(router.config.tcp);
                    router.serve_listener(listener, shutdown.wait()).await
                },
            )?); // coverage: unreachable (os: a socket option fails after the first slot's bind succeeded on the same address)
        }
        Ok(PerSlotServer {
            local_addr: Some(local_addr),
            stats,
            shutdown,
            threads,
            finished,
        })
    }

    /// [`serve`](Self::serve) with HTTP/3 too: every slot serves h2 on its
    /// TCP socket and HTTP/3 on its UDP socket, both on `addr`'s port, with
    /// the routers `factory` builds (they need a
    /// [`tls_config`](crate::server::Server::tls_config)). h2 responses
    /// advertise HTTP/3 with `alt-svc`.
    ///
    /// On Linux, HTTP/3 connection IDs name the slot that issued them and
    /// a classic BPF program on the UDP sockets sends each datagram to that
    /// slot (see [`bind_http3_per_slot`](crate::server::bind_http3_per_slot)),
    /// so an HTTP/3 connection survives its client's address changing, and
    /// a steering client can pick its slot. Turn it off with
    /// [`http3_steering(false)`](crate::server::Server::http3_steering) on
    /// the routers; the program is attached only when every slot keeps it
    /// on. Steering pays off most with pinned slots, where slot `i`'s
    /// socket is read on slot `i`'s CPU.
    ///
    /// # Errors
    ///
    /// As [`serve`](Self::serve)'s.
    #[cfg(feature = "http3")]
    pub fn serve_http3<F>(self, addr: SocketAddr, factory: F) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> Router + Send + Sync + 'static,
    {
        let (slots, stats) = self.slots()?;
        let count = slots.len();
        let first =
            per_slot_http3_first_socket(addr).map_err(|source| Error::Bind { addr, source })?;
        let local_addr = first.local_addr().map_err(Error::Io)?;
        let mut listeners = vec![first];
        for _ in 1..count {
            // coverage: unreachable (os: a bind fails after the first slot's bind succeeded on the same address)
            listeners.push(reuse_port_socket(local_addr).map_err(|source| Error::Bind {
                addr: local_addr,
                source,
            })?);
        }
        // coverage: unreachable (os: a UDP bind fails after the first slot's bind succeeded on the same address)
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
        for (index, (slot, (listener, socket))) in slots
            .into_iter()
            .zip(listeners.into_iter().zip(udp))
            .enumerate()
        {
            let factory = factory.clone();
            let shutdown = shutdown.clone();
            let steering = steering.clone();
            threads.extend(spawn_slot(
                index,
                slot.cpu(),
                Done::new(&finished),
                move || async move {
                    let id = slot.id();
                    let mut router = counted(factory(slot.clone()), &slot);
                    router.config.http3_slot = Some(id);
                    if router.config.http3_steering {
                        steering.vote();
                    }
                    let listener = Listener::from_std(listener)?.with_tcp(router.config.tcp);
                    let socket = super::http3::from_std(socket)?;
                    router.serve_h2_h3(listener, socket, shutdown.wait()).await
                },
            )?); // coverage: unreachable (os: a slot fails to start after the first one's bind succeeded)
        }
        Ok(PerSlotServer {
            local_addr: Some(local_addr),
            stats,
            shutdown,
            threads,
            finished,
        })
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
    /// on until [`shutdown`](PerSlotServer::shutdown). The server's
    /// [`local_addr`](PerSlotServer::local_addr) is `None`.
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
                    let (router, listener) = factory(slot.clone()).await.map_err(Error::Io)?;
                    let router = counted(router, &slot);
                    router.serve_listener(listener, shutdown.wait()).await
                },
            )?); // coverage: unreachable (os: a slot fails to start after the first one's bind succeeded)
        }
        Ok(PerSlotServer {
            local_addr: None,
            stats,
            shutdown,
            threads,
            finished,
        })
    }

    /// Starts the slots as [`serve`](Self::serve) does, but binds each
    /// slot's socket on that slot, with compio, and returns once every slot
    /// is pinned (when placed) and listens. The first slot binds `addr`;
    /// the others share its port. This one is for a caller already inside
    /// a compio runtime, which can't block; under `--cfg compio_sim` it is
    /// the only way to start simulated cores on an address.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for zero slots or a placement that can't be met,
    /// [`Error::Bind`] when a slot can't bind its socket, and
    /// [`Error::Io`] when a slot's thread can't start or be pinned. With
    /// `--cfg compio_sim`, [`Error::Config`] when the caller's simulated
    /// process has fewer slots, before anything binds.
    pub async fn start<F>(self, addr: SocketAddr, factory: F) -> Result<PerSlotServer, Error>
    where
        F: Fn(Slot) -> Router + Send + Sync + 'static,
    {
        self.start_probing(addr, Arc::new(factory), &mut || free_tcp_port(addr))
            .await
    }
}

/// Servers running on several slots, started by [`PerSlot`].
#[derive(Debug)]
pub struct PerSlotServer {
    /// The shared address; none when the application made the listeners.
    local_addr: Option<SocketAddr>,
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
