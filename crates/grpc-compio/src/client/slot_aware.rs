//! A channel that learns which server slot owns each route key, from the
//! `compio-owner-slot` hint on responses, and sends each call on a
//! connection steered to its key's owner slot (`CONNECT slot-K`).

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use http::uri::Authority;

use super::endpoint::Target;
use super::hints::{BYTES_PER_HINT, HintCache, OWNER_SLOT, parse_owner_slot};
use super::limit::CallLimits;
use super::observe::ClientObservers;
use super::owner::channel::shut_down;
use super::owner::queue::Queue;
use super::steering::{STEERED_IDLE, SteerTo};
use super::tap::Tap;
use super::{Channel, ClientStream, Endpoint, GrpcService};
use crate::metadata::MetadataMap;
use crate::routing::{Route, RouteKey, RouteRequest, Router, SlotId};
use crate::service::{CallTarget, ClientLayers, ClientNext};
use crate::{Code, Request, Status};

/// The channel's router, boxed.
type RouteFn = dyn Fn(&RouteRequest<'_>) -> Route;

/// The most server slots a channel keeps steered connections to: a bound
/// on what hints can make it open.
const MAX_STEERED_SLOTS: usize = 1024;

/// A channel to a server that routes calls by key (see
/// [`routing`](crate::routing)), which learns which server slot owns each
/// key and sends each call straight to it.
///
/// The channel runs the same [`Router`] as the server
/// ([`route_by`](Self::route_by)) on each outgoing call's path and metadata,
/// to find the call's key. A server that routes calls names the slot that
/// owns a call's key in the `compio-owner-slot` response header; the channel
/// remembers it per key, in a bounded LRU cache
/// ([`hint_memory`](Self::hint_memory)), newest hint first.
///
/// A call whose key has a known owner slot goes on a connection steered to
/// that slot: a TCP connection to `endpoint` that opens with
/// `CONNECT slot-K`, which the server serves on slot K, so the call runs
/// where it arrives. Until that connection is ready, the call goes on the
/// ordinary connection, and the server hands it to the owner slot: a call
/// never waits for a steered connection. A slot whose steered connection
/// fails is backed off, as any connection is, and its calls take the
/// ordinary connection meanwhile; so do calls for a slot the server says it
/// doesn't have, and calls without a key. A call that finds its steered
/// connection broken before it was sent goes on the ordinary connection. A
/// missing or stale hint never fails a call: at worst the server hands the
/// call on, and its answer corrects the hint.
///
/// Wait-for-ready (the call's [`Request::set_wait_for_ready`], or
/// `waitForReady` in the service config) applies to the call as a whole, as
/// in gRPC C++: a call never waits for a *steered* connection, but the
/// ordinary connection it falls back to waits for ready as asked, so such a
/// call fails only once the ordinary connection can't take it either.
///
/// Steered connections follow `endpoint`'s settings: through its proxy, if
/// it has one, with `CONNECT slot-K` inside the tunnel; up to
/// [`Endpoint::max_connections_per_address`] of them per server slot, the
/// next opening only when those to the slot are at the server's stream
/// limit. Each closes after 30 s with no streams, and opens again when a
/// call for its slot comes. The ordinary connection keeps `endpoint`'s
/// [`idle_timeout`](Endpoint::idle_timeout).
///
/// Over HTTP/3 ([`Endpoint::http3`]), a steered connection's first QUIC
/// Initial names the slot in place of `CONNECT slot-K`, with the same idle
/// close, backoff and limit. There is no `X-Slot-Id`: when calls on a
/// connection steered to a slot keep naming that slot as their owner,
/// steering to it stops and the connection stays, until it idles out and a
/// later hint dials the slot again. Steering needs a network
/// address: with a Unix socket, an in-process listener or a connector of
/// your own, every call takes the ordinary connection.
///
/// Like [`Channel`], it is cheap to clone and `!Send`: make one per client
/// slot. Each channel learns on its own; clones share what they learned.
///
/// ```no_run
/// use grpc_compio::client::{SlotAwareChannel, Endpoint};
/// use grpc_compio::routing::{Route, RouteKey, RouteRequest};
///
/// let channel = SlotAwareChannel::new(Endpoint::from_static("http://10.0.0.1:50051"))
///     .route_by(|req: &RouteRequest| {
///         match req.metadata().get("shard-id").and_then(|v| v.to_str().ok()?.parse::<u64>().ok()) {
///             Some(shard) => Route::Key(RouteKey::from(shard)),
///             None => Route::Here,
///         }
///     });
/// // Use it as any channel: `MyClient::new(channel.clone())`.
/// ```
#[derive(Clone)]
pub struct SlotAwareChannel {
    shared: Rc<Shared>,
    /// Finds each call's key; none routes nothing.
    router: Option<Rc<RouteFn>>,
    /// The slot every call goes to, from [`to_slot`](Self::to_slot); none
    /// sends each call to its key's owner, as far as the hints say.
    slot: Option<SlotId>,
    /// The layers every call goes through, outermost first.
    layers: ClientLayers,
    /// The endpoint's observers: they see each call once, before the
    /// layers, whichever connection takes it (the channels underneath
    /// observe nothing).
    observers: ClientObservers,
}

struct Shared {
    /// The ordinary connection, to `endpoint`.
    base: Channel,
    endpoint: Endpoint,
    /// The endpoint's concurrency and rate limits, over every connection
    /// (the channels underneath have none).
    limits: CallLimits,
    /// What the channel learned. Its one owner is this channel: only the
    /// channel's own methods touch it, briefly and never across an await.
    hints: RefCell<HintCache>,
    /// Hints calls heard, on their way into `hints`.
    heard: Rc<Queue<Heard>>,
    /// The channels steered to each slot, made as calls for the slot come.
    /// Touched only by the channel's own methods, never across an await.
    /// Ordered by slot, so that what is done to each (shutting them down,
    /// dropping them) happens in the same order on every run (#176).
    steered: RefCell<BTreeMap<SlotId, Steered>>,
    /// Whether `endpoint` can be steered at all.
    steerable: bool,
    /// `shutdown` ran.
    shut: Cell<bool>,
    /// How long each steered connection stays open with no streams.
    steered_idle: Cell<Duration>,
}

/// The connections steered to one server slot.
struct Steered {
    channel: Channel,
    /// What the last dial heard from the server.
    to: SteerTo,
}

/// What one keyed call heard.
struct Heard {
    key: RouteKey,
    /// The owner slot its response named.
    hint: Option<SlotId>,
    /// The slot whose steered connection it went on.
    steered: Option<SlotId>,
}

impl fmt::Debug for SlotAwareChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hints = self.shared.hints.borrow();
        f.debug_struct("SlotAwareChannel")
            .field("uri", self.shared.endpoint.uri())
            .field("route_by", &self.router.is_some())
            .field("to_slot", &self.slot)
            .field("hints", &hints.len())
            .field("hint_memory", &(hints.capacity() * BYTES_PER_HINT))
            .field("steered_slots", &self.shared.steered.borrow().len())
            .finish()
    }
}

/// Whether connections to `endpoint` can be steered: to a network address,
/// over HTTP/2 or HTTP/3.
fn steerable(endpoint: &Endpoint) -> bool {
    // Over HTTP/3, the connection's first Initial names the slot instead
    // of `CONNECT slot-K`.
    matches!(endpoint.target(), Target::Tcp)
}

impl SlotAwareChannel {
    /// A channel to the server at `endpoint`. Nothing is dialed until the
    /// first call. Without [`route_by`](Self::route_by) it finds no keys,
    /// and works as a plain [`Channel`].
    pub fn new(endpoint: Endpoint) -> Self {
        let observers = ClientObservers::from_endpoint(endpoint.observers_value());
        let limits = endpoint.call_limits();
        let endpoint = endpoint.without_observers().without_limits();
        SlotAwareChannel {
            shared: Rc::new(Shared {
                limits,
                base: endpoint.connect_lazy(),
                steerable: steerable(&endpoint),
                endpoint,
                hints: RefCell::new(HintCache::default()),
                heard: Rc::default(),
                steered: RefCell::default(),
                shut: Cell::new(false),
                steered_idle: Cell::new(STEERED_IDLE),
            }),
            router: None,
            slot: None,
            layers: ClientLayers::default(),
            observers,
        }
    }

    /// Finds each call's key with `router`: the same [`Router`] the server
    /// routes by. A call routed [`Route::Here`] or [`Route::Reject`] has no
    /// key; it goes on the ordinary connection, and the server decides. The
    /// router reads the endpoint's authority as the call's
    /// ([`RouteRequest::authority`]).
    ///
    /// The channel runs the router when it opens a call, before any message
    /// goes out, so [`RouteRequest::message`] is always `None` here. A call
    /// routed [`Route::ReadMessage`] has no key either: it goes on the
    /// ordinary connection, and the server reads its message and routes it.
    /// Such a call learns nothing from the owner slot its response names,
    /// as the channel never knew its key.
    pub fn route_by(mut self, router: impl Router) -> Self {
        self.router = Some(Rc::new(move |req: &RouteRequest<'_>| router.route(req)));
        self
    }

    /// Bounds the memory the hints take to about `bytes` (default 8 MiB):
    /// each remembered key counts as 128 bytes, so the default remembers
    /// 65,536 keys. Past the bound the least recently used key is forgotten
    /// first; under 128 bytes remembers none. A forgotten key costs a
    /// hand-off on the server once, then is learned again. The budget is per
    /// channel (clones share it, so set it before cloning), and briefly up
    /// to about half again while the cache's table grows.
    pub fn hint_memory(self, bytes: usize) -> Self {
        self.shared
            .hints
            .borrow_mut()
            .set_capacity(bytes / BYTES_PER_HINT);
        self
    }

    /// A test knob, not stable API: how long each steered connection stays
    /// open with no streams (default 30 s). Set it before the first call.
    /// It may change or go away in any release.
    #[doc(hidden)]
    pub fn steered_idle_timeout(self, idle: Duration) -> Self {
        self.shared.steered_idle.set(idle);
        self
    }

    /// This channel, with every call going through `layer`, after the
    /// layers added before it: the first added is the outermost. Layers run
    /// on the calling slot, before the channel's router. See
    /// [`ClientLayer`](crate::service::ClientLayer) and [`Channel::layer`].
    pub fn layer(mut self, layer: impl crate::service::ClientLayer) -> Self {
        self.layers.push(layer);
        self
    }

    /// A test knob, not stable API: the slot the server last said owns
    /// `key`, if the channel remembers one. It may change or go away in any
    /// release.
    #[doc(hidden)]
    pub fn cached_slot(&self, key: RouteKey) -> Option<SlotId> {
        let shared = &self.shared;
        shared.learn();
        shared.hints.borrow().peek(key)
    }

    /// A cheap handle that sends every call on the connection steered to
    /// server slot `slot`, whatever its key: for an application that knows
    /// which slot owns what from an assignment table of its own. Use it as
    /// any channel (`MyClient::new(channel.to_slot(slot))`).
    ///
    /// The handle shares this channel's connections, hints, layers and
    /// limits, and its calls behave as calls the hints sent to `slot`: the
    /// steered connection is dialed lazily, closes when idle, and is backed
    /// off after a failed dial, and until it is ready (or when the server
    /// says it has no slot `slot`) calls take the ordinary connection.
    ///
    /// A server steers connections only when it routes by key
    /// (`Server::route_by`), and that routing is also
    /// what takes a call that came on the ordinary connection to its owner;
    /// so give the server the same table as its [`Placement`](crate::routing::Placement).
    /// A call with a key still teaches the channel its owner when the
    /// channel has a [`route_by`](Self::route_by). Without a table, use
    /// `route_by` and the hints instead.
    pub fn to_slot(&self, slot: SlotId) -> Self {
        SlotAwareChannel {
            slot: Some(slot),
            ..self.clone()
        }
    }

    /// Shuts the channel (and its clones) down for good, as
    /// [`Channel::shutdown`]: calls in flight and every later call end with
    /// `Cancelled`, on the ordinary and the steered connections alike (the
    /// steered ones in slot order).
    pub fn shutdown(&self) {
        let shared = &self.shared;
        if shared.shut.replace(true) {
            return;
        }
        shared.base.shutdown();
        for steered in shared.steered.borrow().values() {
            steered.channel.shutdown();
        }
    }

    /// Opens a call past the layers.
    async fn open(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        self.observers
            .open(request, |request| {
                self.open_unobserved(path, request, max_response_size)
            })
            .await
    }

    async fn open_unobserved(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let shared = &self.shared;
        if shared.shut.get() {
            return Err(shut_down());
        }
        let key = match &self.router {
            Some(router) => match router(&RouteRequest::new(
                shared.endpoint.authority_value().map(Authority::as_str),
                path,
                request.metadata(),
            )) {
                Route::Key(key) => Some(key),
                // The server rejects or runs it where it arrives.
                _ => None,
            },
            None => None,
        };
        let slot = self.slot.or_else(|| key.and_then(|key| shared.hinted(key)));
        let mut steered = None;
        let stream = match shared.connection(slot) {
            Some((slot, channel)) => {
                // A steered channel never waits for ready, whatever the call
                // or the service config ask (`Channel::call`): one that
                // broke fails the call at once. Such an error means nothing
                // of the call was sent, and the request comes back as it
                // went, so the ordinary connection takes the call, waiting
                // for ready there if the call asked to. No copy of the
                // request is kept for that.
                match channel
                    .call_or_hand_back(path, request, max_response_size)
                    .await
                {
                    Ok(stream) => {
                        steered = Some(slot);
                        stream
                    }
                    Err(unsent) if unsent.status.code() == Code::Unavailable => {
                        let status = &unsent.status;
                        tracing::debug!(%slot, %status, "steered connection unavailable");
                        shared.base.resend(path, unsent, max_response_size).await?
                    }
                    Err(unsent) => return Err(unsent.status),
                }
            }
            None => shared.base.call(path, request, max_response_size).await?,
        };
        if let Some(key) = key {
            stream.add_tap(Box::new(HintTap {
                key,
                steered,
                heard: shared.heard.clone(),
                headers_seen: Cell::new(false),
            }));
        }
        Ok(stream)
    }
}

impl CallTarget for SlotAwareChannel {
    fn open<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
        Box::pin(SlotAwareChannel::open(
            self,
            path,
            request,
            max_response_size,
        ))
    }
}

impl GrpcService for SlotAwareChannel {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let deadline = |request: &Request<()>| self.shared.base.deadline_of(request);
        self.observers
            .call(path, request, deadline, |request| {
                self.call_layers(path, request, max_response_size)
            })
            .await
    }
}

impl SlotAwareChannel {
    /// Runs a call through the layers, then opens it.
    async fn call_layers(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        // The endpoint's limits cover every call, whichever connection
        // takes it.
        let place = self
            .shared
            .limits
            .admit_if_any(|| self.shared.base.deadline_of(&request))
            .await?;
        let stream = match self.layers.get() {
            None => self.open(path, request, max_response_size).await,
            Some(layers) => {
                ClientNext::new(layers, self, max_response_size)
                    .run(path, request)
                    .await
            }
        }?;
        super::limit::hold(&stream, place);
        Ok(stream)
    }
}

mod hints;

use self::hints::*;

#[cfg(test)]
mod tests;
