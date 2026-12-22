//! What each slot does when [`PerSlot::serve`] or [`PerSlot::start`] starts
//! it: runs the closure on its own thread, checks the servers it returns,
//! takes its sockets, and once every slot is ready, serves each server on
//! its own sockets.

use super::*;
use crate::server::slots::Gate;

/// One server's sockets on one slot: its TCP listener, and for an HTTP/3
/// server its UDP socket and the steering votes of its socket group.
pub(super) struct Sockets {
    /// The address the server asked for (`Server::listen`).
    pub(super) requested: SocketAddr,
    pub(super) tcp: std::net::TcpListener,
    pub(super) udp: Option<Udp>,
}

/// An HTTP/3 server's UDP socket on one slot, and its group's steering
/// votes.
#[cfg(feature = "http3")]
pub(super) type Udp = (std::net::UdpSocket, Arc<SteeringVotes>);

/// No HTTP/3 without the feature.
#[cfg(not(feature = "http3"))]
pub(super) type Udp = std::convert::Infallible;

/// What a slot reports of each of its servers, in its closure's order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Shape {
    pub(super) addr: SocketAddr,
    pub(super) http3: bool,
}

/// What a slot shares with the start.
pub(super) struct SlotStart {
    /// Set once the slot's closure returned its servers (or why not).
    pub(super) shapes: Arc<Report<Vec<Shape>>>,
    /// Set by the start: the slot's sockets, matching slot 0's servers.
    pub(super) sockets: Arc<Report<Vec<Sockets>>>,
    /// Set once the slot is ready to serve, or why it can't.
    pub(super) ready: Arc<Report<()>>,
    /// Set by the start: serve (`true`), or stop (`false`).
    pub(super) gate: Arc<Report<bool>>,
    pub(super) end: Arc<SlotEnd>,
    pub(super) shutdown: Arc<Shutdown>,
}

/// Runs slot `slot`: `factory`'s servers, once the start lets it.
pub(super) async fn run<F, S>(slot: Slot, factory: Arc<F>, start: SlotStart)
where
    F: Fn(Slot) -> S + Send + Sync + 'static,
    S: IntoIterator<Item = Router>,
{
    let SlotStart {
        shapes,
        sockets,
        ready,
        gate,
        end,
        shutdown,
    } = start;
    let panics = Panics {
        slot: slot.id(),
        shapes: &shapes,
        ready: &ready,
    };
    let routers = match prepare(factory(slot.clone()), &slot) {
        Ok(routers) => {
            shapes.set(Ok(routers.iter().map(shape).collect()));
            routers
        }
        Err(error) => {
            shapes.set(Err(error));
            return end.record(Ok(()));
        }
    };
    let paired = match sockets.wait().await {
        Ok(sockets) => pair(routers, sockets, &slot),
        // The start failed, or gave up on this slot.
        Err(_) => return end.record(Ok(())),
    };
    let paired = paired.and_then(|mut paired| check(&mut paired).map(|()| paired));
    let paired = match paired {
        Ok(paired) => {
            ready.set(Ok(()));
            paired
        }
        Err(error) => {
            ready.set(Err(error));
            return end.record(Ok(()));
        }
    };
    // Ready: a panic from here on stops the slot as it serves.
    drop(panics);
    match gate.wait().await {
        Ok(true) => {
            let served = serve_all(paired, slot.id(), &shutdown).await;
            // Its servers have all stopped: a hand-off to the slot fails at
            // once instead of waiting in an inbox nobody drains.
            slot.slot_group().close_inbox(slot.id());
            end.record(served);
        }
        // The start failed, or gave up on this slot.
        _ => end.record(Ok(())),
    }
}

/// Fails the start at once if slot `slot` panics before it is ready (its
/// closure, say), instead of once the startup timeout is up.
struct Panics<'a> {
    slot: crate::routing::SlotId,
    shapes: &'a Report<Vec<Shape>>,
    ready: &'a Report<()>,
}

impl Drop for Panics<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            let panicked = || {
                Error::Io(io::Error::other(format!(
                    "slot {} panicked as it started (in PerSlot's closure?)",
                    self.slot
                )))
            };
            self.shapes.set(Err(panicked()));
            self.ready.set(Err(panicked()));
        }
    }
}

/// `routers`, checked, each serving as `slot`.
fn prepare<S: IntoIterator<Item = Router>>(routers: S, slot: &Slot) -> Result<Vec<Router>, Error> {
    let mut routers: Vec<Router> = routers.into_iter().collect();
    if routers.is_empty() {
        return Err(Error::Config(format!(
            "PerSlot's closure returned no servers for slot {}",
            slot.id()
        )));
    }
    let mut seen: Vec<SocketAddr> = Vec::with_capacity(routers.len());
    for router in &mut routers {
        let Some(addr) = router.listen_addr() else {
            return Err(Error::Config(
                "every server PerSlot runs needs an address: set it with Server::listen".to_owned(),
            ));
        };
        // Port 0 picks a port per server: several servers may ask for it.
        // Otherwise the port is the server's lane, so on another IP too
        // it may serve once.
        if addr.port() != 0 && seen.iter().any(|other| other.port() == addr.port()) {
            return Err(Error::Config(format!(
                "port {} is listed twice on slot {} ({addr}); give each server its own port",
                addr.port(),
                slot.id()
            )));
        }
        seen.push(addr);
        #[cfg(feature = "http3")]
        if router.http3_enabled() && !router.has_tls() {
            return Err(Error::Config(format!(
                "the server on {addr} serves HTTP/3 (Server::http3), which needs a tls_config"
            )));
        }
        router.serve_as_slot(slot)?;
    }
    Ok(routers)
}

fn shape(router: &Router) -> Shape {
    Shape {
        addr: router
            .listen_addr()
            .expect("prepared routers have an address"),
        #[cfg(feature = "http3")]
        http3: router.http3_enabled(),
        #[cfg(not(feature = "http3"))]
        http3: false,
    }
}

/// Each of `routers` with the sockets bound for its address: by address,
/// not by place (servers asking for the same port-0 address are paired in
/// their order). Fails unless `routers` serve exactly the addresses slot 0
/// serves, in the same way (HTTP/3 or not).
fn pair(
    routers: Vec<Router>,
    mut sockets: Vec<Sockets>,
    slot: &Slot,
) -> Result<Vec<(Router, Sockets)>, Error> {
    let mismatch = |sockets: &[Sockets], routers: &[Router]| {
        let theirs: Vec<SocketAddr> = sockets.iter().map(|s| s.requested).collect();
        let mine: Vec<SocketAddr> = routers.iter().filter_map(Router::listen_addr).collect();
        Error::Config(format!(
            "slot {} serves {mine:?} but slot 0 serves {theirs:?}; every slot must serve the same \
             addresses (Server::listen), and each the same way (Server::http3)",
            slot.id()
        ))
    };
    if routers.len() != sockets.len() {
        return Err(mismatch(&sockets, &routers));
    }
    let mut paired = Vec::with_capacity(routers.len());
    let mut routers = routers.into_iter();
    while let Some(router) = routers.next() {
        let shape = shape(&router);
        let at = sockets
            .iter()
            .position(|s| s.requested == shape.addr && s.udp.is_some() == shape.http3);
        match at {
            Some(at) => paired.push((router, sockets.remove(at))),
            None => {
                let rest: Vec<Router> = std::iter::once(router).chain(routers).collect();
                let mut all: Vec<Router> = paired.into_iter().map(|(router, _)| router).collect();
                all.extend(rest);
                return Err(mismatch(&sockets, &all));
            }
        }
    }
    Ok(paired)
}

/// Fails on what each server would find only as it starts serving on its
/// sockets: settings it can't serve with on its bound port, and for an
/// HTTP/3 server, a TLS config QUIC refuses. Checked before the slot reports
/// ready, so the start fails instead of returning with a server dead.
fn check(paired: &mut [(Router, Sockets)]) -> Result<(), Error> {
    for (router, sockets) in paired {
        let port = sockets.tcp.local_addr()?.port();
        router
            .routes
            .slot
            .set_lane(crate::routing::Lane::Port(port));
        router.check_settings()?;
        #[cfg(feature = "http3")]
        if sockets.udp.is_some() {
            router.check_http3()?;
        }
    }
    Ok(())
}

/// Serves every server of slot `id`, each as its own task, until each has
/// stopped: one failing doesn't stop the others. Every server is spawned
/// before any runs, so each takes its hand-offs and steered connections
/// before the slot's inbox is drained. The first error wins.
async fn serve_all(
    paired: Vec<(Router, Sockets)>,
    id: crate::routing::SlotId,
    shutdown: &Arc<Shutdown>,
) -> Result<(), Error> {
    let mut tasks: Vec<rt::JoinHandle<Result<(), Error>>> = paired
        .into_iter()
        .map(|(router, sockets)| rt::spawn(serve_one(router, sockets, id, shutdown.clone().wait())))
        .collect();
    let mut first = Ok(());
    while !tasks.is_empty() {
        // Whichever server stops first, in any order.
        let (at, ended) = poll_fn(|cx| {
            for (at, task) in tasks.iter_mut().enumerate() {
                if let std::task::Poll::Ready(ended) = std::pin::Pin::new(task).poll(cx) {
                    return std::task::Poll::Ready((at, ended));
                }
            }
            std::task::Poll::Pending
        })
        .await;
        // That task has ended: its handle has nothing left to cancel.
        drop(tasks.swap_remove(at));
        match ended {
            // The first error is the slot's (`join` returns it); each is
            // logged, as the others keep serving.
            Ok(ended) => {
                if let Err(error) = &ended {
                    tracing::error!(slot = %id, %error, "a server of the slot stopped");
                }
                first = first.and(ended);
            }
            // A server panicked (`HandlerPanics::Propagate`): the slot's
            // state may be half-updated, so the whole slot stops, every
            // server on it, as it did with one server.
            Err(_) => panic!("a server of slot {id} panicked: the slot stops"),
        }
    }
    first
}

/// Serves one server on its sockets until `signal`.
async fn serve_one(
    router: Router,
    sockets: Sockets,
    id: crate::routing::SlotId,
    signal: impl Future<Output = Option<Duration>>,
) -> Result<(), Error> {
    let listener = Listener::from_std(sockets.tcp)?.with_tcp(router.config.tcp);
    match sockets.udp {
        None => {
            let _ = id;
            router
                .serve_listener(listener, signal, Gate::default())
                .await
        }
        #[cfg(feature = "http3")]
        Some((udp, votes)) => {
            let mut router = router;
            router.config.http3_slot = Some(id);
            if router.config.http3_steering {
                votes.vote();
            }
            let socket = super::super::http3::from_std(udp)?;
            router
                .serve_h2_h3(listener, socket, signal, Gate::default())
                .await
        }
        #[cfg(not(feature = "http3"))]
        Some(never) => match never {},
    }
}

#[cfg(test)]
mod tests;
