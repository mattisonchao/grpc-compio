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

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use http::request::Parts;
use http::{HeaderMap, HeaderValue, Response, StatusCode};

use crate::codec::Chunk;
use crate::metadata::MetadataMap;
use crate::routing::{
    Gauge, Lane, Lookup, OWNER_SLOT, Open, Placement, RemoteTarget, Route, RouteKey, RouteRequest,
    Router, Slot, SlotId, follows_redirects,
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
    fn resolve(&self, key: RouteKey, req: &RouteRequest<'_>) -> Answer;
}

impl<P: Placement> DynPlacement for P {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Placement::lookup(self, key)
    }

    fn resolve(&self, key: RouteKey, req: &RouteRequest<'_>) -> Answer {
        Placement::resolve(self, key, req)
    }
}

/// A server's slot routing: the slot it serves as, and how it finds each
/// call's owner. Without [`set_route`](Self::set_route) every call runs
/// where it arrives.
#[derive(Clone, Default)]
pub(crate) struct SlotRouting {
    slot: Option<Slot>,
    route: Option<Rc<RouteBy>>,
    /// Which of the slot's servers this is.
    lane: Lane,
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
    /// What the router says of the call with `head`, and with `ahead`, its
    /// first request message, once that was read.
    fn route(&self, head: &mut Parts, ahead: Option<&ReadAhead>) -> Route {
        with_request(head, ahead, |req| (self.router)(req))
    }

    /// Asks the placement for the owner of `key`, which its lookup missed,
    /// for the call with `head` (and `ahead`, its first message, if read).
    fn resolve(
        &self,
        key: RouteKey,
        steered: Option<SlotId>,
        head: &mut Parts,
        ahead: Option<&ReadAhead>,
    ) -> Resolve {
        Resolve {
            key,
            steered,
            answer: with_request(head, ahead, |req| self.placement.resolve(key, req)),
        }
    }
}

/// `look` at the call with `head` and the first message `ahead` read of
/// it, if any; the head keeps its headers.
fn with_request<T>(
    head: &mut Parts,
    ahead: Option<&ReadAhead>,
    look: impl FnOnce(&RouteRequest<'_>) -> T,
) -> T {
    let metadata = MetadataMap::from_headers(std::mem::take(&mut head.headers));
    // The authority as host-scoped services match it: `:authority`, else
    // the `Host` header.
    let authority = match head.uri.authority() {
        Some(authority) => Some(authority.as_str()),
        None => metadata.get("host").and_then(|host| host.to_str().ok()),
    };
    let req =
        RouteRequest::new(authority, head.uri.path(), &metadata).with_message(first_of(ahead));
    let seen = look(&req);
    head.headers = metadata.into_headers();
    seen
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
    /// The router reads the call's first request message first
    /// (`Route::ReadMessage`).
    ReadMessage,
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
    /// The router of the server at this end of a bridge reads the call's
    /// first request message first (`Route::ReadMessage`).
    ReadMessage(Parcel),
}

/// The owner slot to name in a call's response: none when the call came on
/// a connection steered to that slot already.
fn hint(owner: SlotId, steered: Option<SlotId>) -> Option<SlotId> {
    (steered != Some(owner)).then_some(owner)
}

impl SlotRouting {
    /// Whether this server may hand its calls to other slots: it routes
    /// calls (`route_by`) or joined a bridge.
    pub(crate) fn hands_off(&self) -> bool {
        self.route.is_some() || self.bridge.is_some()
    }

    /// Serves as `slot`'s server on `lane`.
    pub(crate) fn set_slot(&mut self, slot: &Slot, lane: Lane) {
        self.slot = Some(slot.clone());
        self.lane = lane;
    }

    /// Which of its slot's servers this is.
    pub(crate) fn lane(&self) -> Lane {
        self.lane
    }

    /// Counts one more `gauge` on this server's slot while the returned
    /// value lives; nothing for a server without a slot.
    pub(crate) fn open(&self, gauge: Gauge) -> Option<Open> {
        let slot = self.slot.as_ref()?;
        Some(Open::new(slot, gauge))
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

    /// Fails on settings that need the server to be on slots, for one that
    /// isn't, and on a second bridge.
    pub(crate) fn check(&self) -> Result<(), Error> {
        let wrong = if self.route.is_some() && self.slot.is_none() {
            "Server::route_by needs a server on slots: add it with Slots::add_server"
        } else if self.bridge.is_some() && self.slot.is_none() {
            "Server::bridge needs a server on slots (Slots::add_server): calls cross to a slot"
        } else if self.bridges > 1 {
            "Server::bridge was called twice on one server; a server joins one bridge"
        } else {
            return Ok(());
        };
        Err(Error::Config(wrong.to_owned()))
    }

    /// Routes a new call, on the slot that accepted it. `steered`: the slot
    /// its connection is steered to, if any.
    pub(crate) fn route(&self, head: &mut Parts, steered: Option<SlotId>) -> Routed {
        // The default router: every call runs where it arrives.
        let (Some(route), Some(slot)) = (&self.route, &self.slot) else {
            return Routed::Placed(Placed::Run { hint: None });
        };
        let key = match route.route(head, None) {
            Route::Key(key) => key,
            Route::Here => return Routed::Placed(Placed::Run { hint: None }),
            Route::Reject(status) => return Routed::Reject(status),
            Route::Bridge => return Routed::Bridge,
            Route::ReadMessage => return Routed::ReadMessage,
        };
        place_key(route, slot, key, steered, head, None)
    }

    /// Routes a call again, on the slot that accepted it, once its first
    /// request message, `ahead`, was read for its router
    /// (`Route::ReadMessage`).
    pub(crate) fn route_read(
        &self,
        head: &mut Parts,
        ahead: &ReadAhead,
        steered: Option<SlotId>,
    ) -> Routed {
        let (Some(route), Some(slot)) = (&self.route, &self.slot) else {
            return Routed::Placed(Placed::Run { hint: None }); // coverage: unreachable (only a router asks for the message)
        };
        match self.ask_read(route, head, ahead) {
            Ok(Route::Key(key)) => place_key(route, slot, key, steered, head, Some(ahead)),
            Ok(Route::Bridge) => Routed::Bridge,
            Ok(Route::Reject(status)) | Err(status) => Routed::Reject(status),
            Ok(_) => Routed::Placed(Placed::Run { hint: None }),
        }
    }

    /// The router's answer for a call whose first message, `ahead`, it
    /// has: `Err` (`Internal`) when it asks for the message again.
    fn ask_read(
        &self,
        route: &RouteBy,
        head: &mut Parts,
        ahead: &ReadAhead,
    ) -> Result<Route, Status> {
        match route.route(head, Some(ahead)) {
            Route::ReadMessage => {
                if Warned::first(&self.warned.read_again) {
                    // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                    tracing::warn!(
                        method = head.uri.path(),
                        "the router answered Route::ReadMessage for a call whose request \
                         message it had: answered INTERNAL"
                    );
                }
                Err(Status::internal(
                    "the server's router asked for the request message twice",
                ))
            }
            route => Ok(route),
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

/// Where a call for `key` goes from `slot`, as `route`'s placement says;
/// `ahead` is its first request message, if it was read.
fn place_key(
    route: &RouteBy,
    slot: &Slot,
    key: RouteKey,
    steered: Option<SlotId>,
    head: &mut Parts,
    ahead: Option<&ReadAhead>,
) -> Routed {
    match route.placement.lookup(key) {
        Lookup::Slot(owner) => Routed::Placed(place(slot.id(), key, owner, steered)),
        Lookup::Here => Routed::Placed(Placed::Run { hint: None }),
        Lookup::Miss => Routed::Resolve(route.resolve(key, steered, head, ahead)),
        Lookup::Remote(target) => Routed::Reject(redirect(&target, &head.headers)),
    }
}

/// The answer to a call, with request `headers`, whose key the server at
/// `target` owns: a redirect there. The call never runs here.
///
/// Every client gets the redirect, whether or not it says it follows
/// redirects ([`follows_redirects`]): one that doesn't sees an ordinary
/// `UNAVAILABLE`, and its retry policy decides.
fn redirect(target: &RemoteTarget, headers: &HeaderMap) -> Status {
    let _follows = follows_redirects(headers);
    target.to_status()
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
mod read_ahead;
mod stream;

use self::bridge::{Crossing, Warned};
pub(crate) use self::hand_off::InboxHold;
pub(crate) use self::read_ahead::*;
pub(crate) use self::stream::*;

#[cfg(test)]
use self::hand_off::{arrive, forward};

#[cfg(test)]
mod tests;
