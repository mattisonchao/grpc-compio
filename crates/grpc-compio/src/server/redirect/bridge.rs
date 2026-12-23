//! Calls crossing a [`ServerBridge`]: sent from the slot that accepted them to a
//! slot at the bridge's far end, whose server routes them as its own.

use std::cell::Cell;

use super::hand_off::{arrive, run};
use super::*;
use crate::server::authenticate::{Authenticated, Check};
use crate::server::bridge::{ATTACH_WAIT, Peer};
use crate::server::builder::SlotRoutes;
use crate::server::shutdown::Watch;

/// Whether, and how far, a call has crossed a bridge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Crossing {
    /// It didn't.
    No,
    /// It crossed, and the far end's server has yet to route it.
    Arriving,
    /// It crossed, and the far end's server routed it.
    Crossed,
}

/// What a server has warned about, so it warns once.
#[derive(Debug, Default)]
pub(crate) struct Warned {
    /// A call routed to `Route::Bridge` on a server without a bridge.
    no_bridge: Cell<bool>,
    /// A call that crossed a bridge routed to `Route::Bridge` again.
    again: Cell<bool>,
    /// A router that asked for a request message it had already
    /// (`Route::ReadMessage`).
    pub(super) read_again: Cell<bool>,
    /// A forwarded call whose key another server owns again.
    #[cfg_attr(not(feature = "client"), allow(dead_code))]
    pub(super) forwarded: Cell<bool>,
}

impl Warned {
    /// Whether `flag` is warned about for the first time now.
    pub(super) fn first(flag: &Cell<bool>) -> bool {
        !flag.replace(true)
    }
}

impl SlotRouting {
    /// Joins the server to `bridge` (`Server::bridge`).
    pub(crate) fn set_bridge(&mut self, bridge: &ServerBridge) {
        self.bridge = Some(bridge.clone());
        self.bridges = self.bridges.saturating_add(1);
    }

    /// Whether the server joined a bridge.
    pub(crate) fn has_bridge(&self) -> bool {
        self.bridge.is_some()
    }

    /// Sends a call this server's router sent to `Route::Bridge` to the
    /// bridge's far end. Ready when the call has ended there; `None` when
    /// it was answered here (the server has no bridge).
    ///
    /// Before the far end has had a server, the call waits for one, at most
    /// [`ATTACH_WAIT`] and never past its deadline, or until `stop` fires;
    /// then, or once the far end has stopped, it fails `Unavailable`.
    pub(crate) fn bridge_off<S: ServerStream + Send>(
        &self,
        head: Parts,
        mut stream: S,
        content_type: &HeaderValue,
        deadline: Option<Instant>,
        stop: Watch,
    ) -> Option<Ended> {
        let (Some(bridge), Some(slot)) = (&self.bridge, &self.slot) else {
            if Warned::first(&self.warned.no_bridge) {
                // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                tracing::warn!(
                    method = head.uri.path(),
                    "the router sent a call to Route::Bridge, but this server has no bridge \
                     (Server::bridge): answered UNAVAILABLE"
                );
            }
            let status = Status::unavailable("this server has no bridge for the call");
            refuse(&mut stream, content_type, &status);
            return None;
        };
        // The far end's own policy decides: what this end checked doesn't
        // count there. (A read the far end makes, its policy checks.)
        if let Some(ahead) = stream.read_ahead_mut() {
            ahead.authorized = false;
        }
        let (ended, call_ended) = ended();
        let parcel = Parcel(Some(Moving {
            head,
            stream: Box::new(stream),
            content_type: content_type.clone(),
            deadline,
            key: RouteKey::from(0),
            steered: None,
            origin: slot.id(),
            lane: self.lane(),
            // The bridge is one hop of the call's few.
            handoffs: 1,
            crossing: Crossing::Arriving,
            ended: call_ended,
            span: tracing::Span::current(),
        }));
        let me = (slot.set_id(), self.lane());
        let spread = slot.id().index();
        match bridge.peer(me, spread) {
            Peer::NotYet => {
                let bridge = bridge.clone();
                let task = async move {
                    let wait_until = rt::now() + ATTACH_WAIT;
                    let wait_until = deadline.map_or(wait_until, |at| at.min(wait_until));
                    let waited = stop
                        .until(rt::timeout_at(wait_until, bridge.attached(me)))
                        .await;
                    match waited {
                        Some(Ok(())) => cross(&bridge, bridge.peer(me, spread), parcel),
                        _ => not_serving(&bridge, parcel),
                    }
                };
                rt::spawn(task).detach();
            }
            peer => cross(bridge, peer, parcel),
        }
        Some(ended)
    }

    /// A call that crossed a bridge to this slot, and whose first request
    /// message was read for this server's router (`Route::ReadMessage`):
    /// routed again, now with its message.
    pub(crate) fn arrive_read(&self, parcel: Parcel) -> Arrival {
        self.arrive_across(parcel)
    }

    /// A call that just crossed a bridge to this slot: routed by this
    /// server's router and placement, as a new call is.
    pub(super) fn arrive_across(&self, mut parcel: Parcel) -> Arrival {
        let Some(moving) = parcel.0.as_mut() else {
            return Arrival::Gone; // coverage: unreachable (the caller checked the parcel)
        };
        moving.crossing = Crossing::Crossed;
        let Some(slot) = &self.slot else {
            // coverage: unreachable (a server attaches to a bridge only with a slot)
            return match parcel.0.take() {
                Some(moving) => run(moving, None),
                None => Arrival::Gone,
            };
        };
        // From here, this slot drives the call's hand-offs in its set.
        moving.origin = slot.id();
        let Some(route) = &self.route else {
            return match parcel.0.take() {
                Some(moving) => run(moving, None),
                None => Arrival::Gone, // coverage: unreachable (the parcel was there just above)
            };
        };
        // A call whose message was read at the bridge's other end shows it
        // to this router at once.
        let routed = match moving.stream.read_ahead() {
            None => route.route(&mut moving.head, None),
            Some(ahead) => match self.ask_read(route, &mut moving.head, ahead) {
                Ok(routed) => routed,
                Err(status) => {
                    parcel.refuse(status);
                    return Arrival::Gone;
                }
            },
        };
        let key = match routed {
            Route::Key(key) => key,
            Route::ReadMessage => return Arrival::ReadMessage(parcel),
            Route::Here => {
                return match parcel.0.take() {
                    Some(moving) => run(moving, None),
                    None => Arrival::Gone, // coverage: unreachable (the parcel was there just above)
                };
            }
            Route::Reject(status) => {
                parcel.refuse(status);
                return Arrival::Gone;
            }
            Route::Bridge => {
                // A call crosses only to a server with a bridge.
                let bridge = self
                    .bridge
                    .as_ref()
                    .map(ServerBridge::name)
                    .unwrap_or_default();
                if Warned::first(&self.warned.again) {
                    // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                    tracing::warn!(
                        method = moving.head.uri.path(),
                        "the router sent a call that crossed the {bridge} to Route::Bridge \
                         again: answered UNAVAILABLE"
                    );
                }
                parcel.refuse(Status::unavailable(format!(
                    "the call crossed the {bridge} and was routed to cross it again"
                )));
                return Arrival::Gone;
            }
        };
        moving.key = key;
        match route.placement.lookup(key) {
            Lookup::Slot(owner) => self.settle(parcel, Some(owner)),
            Lookup::Here => match parcel.0.take() {
                Some(moving) => run(moving, None),
                None => Arrival::Gone, // coverage: unreachable (the parcel was there just above)
            },
            Lookup::Miss => {
                let ahead = moving.stream.read_ahead();
                let resolve = route.resolve(key, None, &mut moving.head, ahead);
                Arrival::Resolve(parcel, resolve)
            }
            Lookup::Remote(target) => self.arrive_remote(parcel, target),
        }
    }
}

impl Parcel {
    /// Whether it just crossed a bridge from a server without a check of who
    /// sends its calls ([`Authenticate`](crate::server::Authenticate)).
    pub(crate) fn is_unchecked(&self) -> bool {
        self.0.as_ref().is_some_and(|moving| {
            moving.crossing == Crossing::Arriving
                && moving.head.extensions.get::<Authenticated>().is_none()
        })
    }

    /// Runs `check` on it; `false` if that answered it.
    pub(in crate::server) async fn authenticate(
        &mut self,
        check: &Check,
        routes: &SlotRoutes,
    ) -> bool {
        let Some(moving) = self.0.as_mut() else {
            return false; // coverage: unreachable (the caller checked the parcel)
        };
        let (head, stream) = (&mut moving.head, &mut moving.stream);
        let checked = routes
            .authenticate(check, head, stream, moving.deadline)
            .await;
        match checked {
            Ok(()) => true,
            Err(status) => {
                self.refuse(status);
                false
            }
        }
    }
}

/// Sends `parcel` across to `peer`, or answers it `Unavailable` when the far
/// end has no server.
fn cross(bridge: &ServerBridge, peer: Peer, mut parcel: Parcel) {
    let Peer::Ready { slot, lane } = peer else {
        return not_serving(bridge, parcel);
    };
    if let Some(moving) = parcel.0.as_mut() {
        moving.lane = lane;
    } // coverage: unreachable (the parcel has not left yet)
    // A closed inbox (the slot stopped meanwhile) drops the job, and so the
    // parcel, which answers `Unavailable`.
    let key = (slot.set_id(), slot.id());
    let _ = slot.send(move || arrive(key, parcel));
}

/// Answers a call whose bridge has no server at its far end.
fn not_serving(bridge: &ServerBridge, mut parcel: Parcel) {
    parcel.refuse(Status::unavailable(format!(
        "no server serves at the other end of the {}",
        bridge.name()
    )));
}
