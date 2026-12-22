//! Calls crossing a [`ServerBridge`]: sent from the slot that accepted them to a
//! slot at the bridge's far end, whose server routes them as its own.

use std::cell::Cell;

use super::hand_off::{arrive, run};
use super::*;
use crate::server::bridge::{ATTACH_WAIT, Peer};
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
}

impl Warned {
    /// Whether `flag` is warned about for the first time now.
    fn first(flag: &Cell<bool>) -> bool {
        !flag.replace(true)
    }
}

impl SlotRouting {
    /// Joins the server to `bridge` (`Server::bridge`).
    pub(crate) fn set_bridge(&mut self, bridge: &ServerBridge) {
        self.bridge = Some(bridge.clone());
        self.bridges = self.bridges.saturating_add(1);
    }

    /// The lane of a server that only takes the calls that cross its bridge,
    /// if it has one.
    pub(crate) fn bridge_lane(&self) -> Option<Lane> {
        self.bridge.as_ref().map(|bridge| Lane::Bridge(bridge.id()))
    }

    /// Fails a server given two bridges, or a bridge without a slot to
    /// take the calls that cross.
    pub(crate) fn check_bridge(&self) -> Result<(), Error> {
        if self.bridges > 1 {
            return Err(Error::Config(
                "Server::bridge was called twice on one server; a server joins one bridge"
                    .to_owned(),
            ));
        }
        if self.bridge.is_some() && self.slot.is_none() {
            return Err(Error::Config(
                "Server::bridge needs a server on slots (Slots::add_server): calls cross to a slot"
                    .to_owned(),
            ));
        }
        Ok(())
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
            alone: false,
            // The bridge is one hop of the call's few.
            handoffs: 1,
            crossing: Crossing::Arriving,
            ended: call_ended,
            span: tracing::Span::current(),
        }));
        let me = (slot.slot_group().id(), self.lane());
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
        // From here, this slot drives the call's hand-offs in its group.
        moving.origin = slot.id();
        moving.alone = slot.slot_group().single_lane();
        let Some(route) = &self.route else {
            return match parcel.0.take() {
                Some(moving) => run(moving, None),
                None => Arrival::Gone, // coverage: unreachable (the parcel was there just above)
            };
        };
        let key = match route.route(&mut moving.head) {
            Route::Key(key) => key,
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
            Lookup::Miss => Arrival::Resolve(
                parcel,
                Resolve {
                    key,
                    steered: None,
                    answer: route.placement.resolve(key),
                },
            ),
        }
    }
}

/// Sends `parcel` across to `peer`, or answers it `Unavailable` when the far
/// end has no server.
fn cross(bridge: &ServerBridge, peer: Peer, mut parcel: Parcel) {
    let Peer::Ready { group, slot, lane } = peer else {
        return not_serving(bridge, parcel);
    };
    if let Some(moving) = parcel.0.as_mut() {
        moving.lane = lane;
    } // coverage: unreachable (the parcel has not left yet)
    // A closed inbox (the slot stopped meanwhile) drops the job, and so the
    // parcel, which answers `Unavailable`.
    let id = group.id();
    let _ = group.handle(slot).send(move || arrive(id, slot, parcel));
}

/// Answers a call whose bridge has no server at its far end.
fn not_serving(bridge: &ServerBridge, mut parcel: Parcel) {
    parcel.refuse(Status::unavailable(format!(
        "no server serves at the other end of the {}",
        bridge.name()
    )));
}
