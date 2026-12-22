//! Server-side slot routing: a call runs on the slot that owns its key, and
//! its response names that slot (`compio-owner-slot`).
//!
//! On the slot that accepts a call, the server's [`Router`] finds the key
//! and the [`Placement`] its owner: from this slot's own copy
//! ([`Placement::lookup`]), or, when that misses, by awaiting
//! [`Placement::resolve`]. A call for another slot is handed to it, unread:
//! its head and stream go through the owner's inbox, while the connection
//! stays on the accepting slot, which passes the call's frames on. The owner
//! runs the call through its own services, as if it had accepted it: its
//! handler, deadline, observer and flow control are the same as for a call
//! that arrived there.
//!
//! The owner looks the key up again when the call arrives. If it no longer
//! owns the key (it moved, or a view was stale), it sends the call back,
//! still unread, to the accepting slot, which looks the owner up again; a
//! call handed to an owner more than [`MAX_HANDOFFS`] times fails
//! `Unavailable`.
//!
//! The response of every call whose route named an owner slot carries that
//! slot in its first header block ([`Hinted`]), so clients learn where the
//! key lives, unless the call came on a connection steered to that slot.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;
use http::request::Parts;
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use crate::codec::Chunk;
use crate::metadata::MetadataMap;
use crate::routing::{
    Gauge, Lane, Lookup, OWNER_SLOT, Open, Placement, Route, RouteKey, RouteRequest, Router, Slot,
    SlotClaim, SlotGroup, SlotId,
};
use crate::server::bridge::ServerBridge;
use crate::server::stream::{ServerStream, StreamGone};
use crate::server::trailers_only;
use crate::transport::Error;
use crate::{Status, rt};

/// How many times one call may be handed to an owner before it fails with
/// `Unavailable`: the first hand-off, and three more after bounces.
const MAX_HANDOFFS: u32 = 4;

/// The server's router, boxed.
type RouteFn = dyn Fn(&RouteRequest<'_>) -> Route;

/// The placement's answer after a miss.
type Answer = Pin<Box<dyn Future<Output = Option<SlotId>>>>;

/// A [`Placement`], boxed.
trait DynPlacement {
    fn lookup(&self, key: RouteKey) -> Lookup;
    fn resolve(&self, key: RouteKey) -> Answer;
}

impl<P: Placement> DynPlacement for P {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Placement::lookup(self, key)
    }

    fn resolve(&self, key: RouteKey) -> Answer {
        Placement::resolve(self, key)
    }
}

/// A server's slot routing: the slot it serves as, and how it finds each
/// call's owner. Without [`set_route`](Self::set_route) every call runs
/// where it arrives.
#[derive(Clone, Default)]
pub(crate) struct SlotRouting {
    slot: Option<Slot>,
    /// The slot a per-slot server runs this router on, for its counters,
    /// when the router wasn't given it with `Server::slot`.
    counted: Option<Slot>,
    route: Option<Rc<RouteBy>>,
    /// The lane this server serves on, once its listener is known.
    lane: Option<Lane>,
    /// The bridge this server joined (`Server::bridge`), and how many times
    /// it was given one (more than once is a mistake, found at serve).
    bridge: Option<ServerBridge>,
    bridges: u8,
    /// What this server has warned about once already.
    warned: Rc<Warned>,
}

struct RouteBy {
    router: Box<RouteFn>,
    placement: Box<dyn DynPlacement>,
}

impl RouteBy {
    /// What the router says of the call with `head`, which keeps its
    /// headers.
    fn route(&self, head: &mut Parts) -> Route {
        let metadata = MetadataMap::from_headers(std::mem::take(&mut head.headers));
        // The authority as host-scoped services match it: `:authority`, else
        // the `Host` header.
        let authority = match head.uri.authority() {
            Some(authority) => Some(authority.as_str()),
            None => metadata.get("host").and_then(|host| host.to_str().ok()),
        };
        let routed = (self.router)(&RouteRequest::new(authority, head.uri.path(), &metadata));
        head.headers = metadata.into_headers();
        routed
    }
}

impl fmt::Debug for SlotRouting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlotRouting")
            .field("slot", &self.slot.as_ref().map(Slot::id))
            .field("slots", &self.slot.as_ref().map(Slot::count))
            .field("route_by", &self.route.is_some())
            .finish()
    }
}

/// The other slot a call goes to.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Owner {
    key: RouteKey,
    slot: SlotId,
    /// The slot the call's connection is steered to, if any.
    steered: Option<SlotId>,
}

/// Where a new call goes, as far as is known without waiting.
pub(crate) enum Routed {
    /// It runs here or goes to its owner.
    Placed(Placed),
    /// The router sends it across the server's bridge.
    Bridge,
    /// The router refused it with this status.
    Reject(Status),
    /// The placement must be asked first.
    Resolve(Resolve),
}

/// Where a call goes.
pub(crate) enum Placed {
    /// It runs here; its response names `hint` as the owner slot.
    Run { hint: Option<SlotId> },
    /// It goes to its owner slot.
    Move(Owner),
}

/// A call waiting for its placement to resolve its key.
pub(crate) struct Resolve {
    key: RouteKey,
    steered: Option<SlotId>,
    answer: Answer,
}

impl Resolve {
    /// The placement's answer; `None` once `deadline` passes first.
    async fn answer(self, deadline: Option<Instant>) -> (RouteKey, Option<SlotId>, Option<SlotId>) {
        let Resolve {
            key,
            steered,
            answer,
        } = self;
        let owner = match deadline {
            Some(at) => rt::timeout_at(at, answer).await.ok().flatten(),
            None => answer.await,
        };
        (key, steered, owner)
    }
}

/// What becomes of a call handed to this slot.
pub(crate) enum Arrival {
    /// It runs here; its response names `hint` as the owner slot.
    Run(Moving, Option<SlotId>),
    /// It went on to another slot, or was answered.
    Gone,
    /// The placement must be asked first.
    Resolve(Parcel, Resolve),
}

/// The owner slot to name in a call's response: none when the call came on
/// a connection steered to that slot already.
fn hint(owner: SlotId, steered: Option<SlotId>) -> Option<SlotId> {
    (steered != Some(owner)).then_some(owner)
}

impl SlotRouting {
    /// The slot this server serves as, if it was given one.
    pub(crate) fn slot(&self) -> Option<&Slot> {
        self.slot.as_ref()
    }

    pub(crate) fn set_slot(&mut self, slot: &Slot) {
        self.slot = Some(slot.clone());
    }

    /// Sets the lane this server serves on: its listening port.
    pub(crate) fn set_lane(&mut self, lane: Lane) {
        self.lane = Some(lane);
    }

    /// The lane this server serves on (portless until it is known).
    pub(crate) fn lane(&self) -> Lane {
        self.lane.unwrap_or(Lane::Portless)
    }

    /// Counts this server's connections and calls on `slot` (a per-slot
    /// server's), whether or not it was given the slot to route with.
    pub(crate) fn count_on(&mut self, slot: &Slot) {
        self.counted = Some(slot.clone());
    }

    /// Counts one more `gauge` on this server's slot while the returned
    /// value lives; nothing for a server without a slot.
    pub(crate) fn open(&self, gauge: Gauge) -> Option<Open> {
        let slot = self.slot.as_ref().or(self.counted.as_ref())?;
        Some(Open::new(slot.slot_group(), slot.id(), gauge))
    }

    /// The slot this server serves as, if it was given one. Read by HTTP/3.
    #[cfg_attr(not(all(feature = "server", feature = "http3")), allow(dead_code))]
    pub(crate) fn slot_id(&self) -> Option<SlotId> {
        self.slot.as_ref().map(Slot::id)
    }

    pub(crate) fn set_route(&mut self, placement: impl Placement, router: impl Router) {
        self.route = Some(Rc::new(RouteBy {
            router: Box::new(move |req: &RouteRequest<'_>| router.route(req)),
            placement: Box::new(placement),
        }));
    }

    /// The slot this server serves as, when it steers connections with
    /// `CONNECT slot-K`: only with [`set_route`](Self::set_route), so a
    /// server with the default router never parses CONNECT.
    pub(crate) fn steering(&self) -> Option<&Slot> {
        self.route.as_ref().and(self.slot.as_ref())
    }

    /// Checks the settings before serving.
    ///
    /// # Panics
    ///
    /// If the server routes calls but serves as no slot.
    pub(crate) fn check(&self) {
        assert!(
            self.route.is_none() || self.slot.is_some(),
            "Server::route_by needs Server::slot: give the server the Slot it serves as"
        );
    }

    /// Fails if another server serves as this server's slot on its lane
    /// now: one slot has one server per lane (listening port), which takes
    /// that lane's hand-offs and steered connections. Nothing to check
    /// before the lane is known (a port the system has yet to pick).
    pub(crate) fn check_free(&self) -> Result<(), Error> {
        if let Some(slot) = &self.slot
            && slot.slot_group().served_elsewhere(slot.id())
        {
            return Err(served_elsewhere(slot));
        }
        match (&self.slot, self.lane) {
            (Some(slot), Some(lane)) if slot.slot_group().is_claimed(slot.id(), lane) => {
                Err(slot_taken(slot, lane))
            }
            _ => Ok(()),
        }
    }

    /// Routes a new call, on the slot that accepted it. `steered`: the slot
    /// its connection is steered to, if any.
    pub(crate) fn route(&self, head: &mut Parts, steered: Option<SlotId>) -> Routed {
        // The default router: every call runs where it arrives.
        let (Some(route), Some(slot)) = (&self.route, &self.slot) else {
            return Routed::Placed(Placed::Run { hint: None });
        };
        let key = match route.route(head) {
            Route::Key(key) => key,
            Route::Here => return Routed::Placed(Placed::Run { hint: None }),
            Route::Reject(status) => return Routed::Reject(status),
            Route::Bridge => return Routed::Bridge,
        };
        match route.placement.lookup(key) {
            Lookup::Slot(owner) => Routed::Placed(place(slot.id(), key, owner, steered)),
            Lookup::Here => Routed::Placed(Placed::Run { hint: None }),
            Lookup::Miss => Routed::Resolve(Resolve {
                key,
                steered,
                answer: route.placement.resolve(key),
            }),
        }
    }

    /// Where a call goes once its placement resolved its key, or `deadline`
    /// passed first (then it runs here, and ends at its deadline).
    pub(crate) async fn resolve(&self, resolve: Resolve, deadline: Option<Instant>) -> Placed {
        let (key, steered, owner) = resolve.answer(deadline).await;
        match (owner, &self.slot) {
            (Some(owner), Some(slot)) => place(slot.id(), key, owner, steered),
            _ => Placed::Run { hint: None },
        }
    }

    /// Answers a call the router rejected, in one header block.
    pub(crate) fn reject<S: ServerStream>(
        &self,
        stream: &mut S,
        content_type: &HeaderValue,
        status: &Status,
    ) {
        refuse(stream, content_type, status);
    }
}

/// The error for a server given a slot that servers on another thread
/// serve.
fn served_elsewhere(slot: &Slot) -> Error {
    Error::Config(format!(
        "slot {} of this group is served on another thread; every server of a slot runs on \
         that slot's thread, which takes its hand-offs",
        slot.id()
    ))
}

/// The error for a second server given a slot that already has one on
/// its lane.
fn slot_taken(slot: &Slot, lane: Lane) -> Error {
    Error::Config(format!(
        "slot {} of this group already has a server on {lane}; give each server of a slot its own port",
        slot.id()
    ))
}

/// Where a call for `key`, whose owner is `owner`, goes from slot `me`.
fn place(me: SlotId, key: RouteKey, owner: SlotId, steered: Option<SlotId>) -> Placed {
    if owner == me {
        Placed::Run {
            hint: hint(owner, steered),
        }
    } else {
        Placed::Move(Owner {
            key,
            slot: owner,
            steered,
        })
    }
}

/// Marks, in its head's extensions, a call that was handed to another slot,
/// so the server's observer can tell (`CallInfo::is_handed_off`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct HandedOff;

/// A call on its way between slots. Dropped without being run, it answers
/// the client with `Unavailable`.
pub(crate) struct Parcel(Option<Moving>);

/// What crosses between slots: everything needed to run the call.
pub(crate) struct Moving {
    pub(crate) head: Parts,
    pub(crate) stream: Box<dyn ServerStream + Send>,
    pub(crate) content_type: HeaderValue,
    pub(crate) deadline: Option<Instant>,
    key: RouteKey,
    /// The slot the call's connection is steered to, if any.
    steered: Option<SlotId>,
    /// The slot that accepted the call and drives its connection.
    origin: SlotId,
    /// The lane of the server that accepted it: the owner's server on the
    /// same lane runs it.
    lane: Lane,
    /// No slot of the group had had several servers when the call left
    /// (`SlotGroup::single_lane`): then a slot with one server runs the
    /// call whatever its lane, as before slots had lanes.
    alone: bool,
    /// Whether, and how far, the call has crossed a bridge.
    crossing: Crossing,
    /// How many times the call was handed to an owner.
    handoffs: u32,
    /// Tells the accepting slot when the call ends.
    pub(crate) ended: CallEnded,
    /// The span current where the call arrived (its connection's): the
    /// parent of the call's span on the owner slot.
    pub(crate) span: tracing::Span,
}

impl Parcel {
    fn refuse(&mut self, status: Status) {
        if let Some(mut moving) = self.0.take() {
            refuse(&mut moving.stream, &moving.content_type, &status);
        }
    }
}

/// Answers a call that will not run with `status`, in one header block.
fn refuse<S: ServerStream>(stream: &mut S, content_type: &HeaderValue, status: &Status) {
    let answer = trailers_only(
        StatusCode::OK,
        content_type.clone(),
        &mut HeaderMap::new(),
        status,
    );
    let _ = stream.send_headers(answer, true);
}

impl Drop for Parcel {
    fn drop(&mut self) {
        self.refuse(Status::unavailable(
            "the slot that owns the call is not serving",
        ));
    }
}

mod bridge;
mod hand_off;
mod stream;

use self::bridge::{Crossing, Warned};
pub(crate) use self::hand_off::InboxHold;
pub(crate) use self::stream::*;

#[cfg(test)]
use self::hand_off::{arrive, forward};

#[cfg(test)]
mod tests;
