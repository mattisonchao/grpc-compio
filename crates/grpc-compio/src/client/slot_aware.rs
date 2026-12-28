//! A channel that learns where each route key lives: which server, from
//! the redirects servers answer (`grpc-compio-redirect-to`), and which slot
//! on it, from the `compio-owner-slot` hint on responses; it sends each call
//! on a connection steered to its key's owner slot (`CONNECT slot-K`).

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::time::Duration;

use http::uri::Authority;

use super::hints::{BYTES_PER_HINT, HintCache};
use super::limit::CallLimits;
use super::observe::ClientObservers;
use super::owner::queue::Queue;
use super::steering::STEERED_IDLE;
use super::{ClientStream, Endpoint, GrpcService};
use crate::routing::{RouteKey, Router, SlotId};
use crate::service::{CallTarget, ClientInterceptors, ClientNext};
use crate::{Request, Status};

/// The channel's router, boxed.
type RouteFn = dyn Fn(&crate::routing::RouteRequest<'_>) -> crate::routing::Route;

/// The most server slots a channel keeps steered connections to, per
/// server: a bound on what hints can make it open.
const MAX_STEERED_SLOTS: usize = 1024;

/// The most servers a channel keeps connections to: a bound on what
/// redirects can make it open. A redirect to one more is not followed.
const MAX_SERVERS: usize = 1024;

/// The most redirects a call follows by default.
const DEFAULT_MAX_REDIRECTS: u32 = 3;

/// A channel to servers that route calls by key (see
/// [`routing`](crate::routing)), which learns where each key lives and
/// sends each call straight there: to the server that owns the key, and to
/// the slot on it that owns the key.
///
/// The channel runs the same [`Router`] as the servers
/// ([`route_by`](Self::route_by)) on each outgoing call's path and
/// metadata, to find the call's key.
///
/// # Many servers
///
/// The channel starts with `endpoint`'s server and the
/// [`seeds`](Self::seeds), and sends each call to the server it last heard
/// owns the call's key, or to a seed while it knows none. A server whose
/// [`Placement`](crate::routing::Placement) says another server owns the
/// key doesn't run the call: it redirects it
/// ([`RemoteTarget`](crate::routing::RemoteTarget)). The channel follows
/// the redirect: it remembers which keys the target owns (the redirect's
/// range, or the one key), and sends the call again there, so the
/// application never sees it. A redirected call never ran, so this is safe
/// for any call. It follows at most [`max_redirects`](Self::max_redirects)
/// redirects per attempt (3 by default); one more reaches the application
/// as the `UNAVAILABLE` it is, with the redirect in its trailers. A call
/// whose request outgrew its buffer (the endpoint's
/// [`retry_buffer_size`](Endpoint::retry_buffer_size), 256 KiB by default)
/// before the server answered is not sent again either.
///
/// A stream that is redirected before its first response message is
/// opened again at the target the same way, even after its response
/// headers arrived (the target's are then dropped). Once a response
/// message has arrived, a redirect ends the stream with `UNAVAILABLE` and
/// the redirect in its trailers, for the application to resume it.
///
/// A server that can't be reached is forgotten: the keys the channel placed
/// on it go back to the seeds, and the call goes to the next seed, without
/// waiting for a ready connection on the way (the last server tried waits
/// as the call asks). When no server answers, the call fails
/// `UNAVAILABLE`.
///
/// A server lost after the call went out (its connection fails before the
/// response headers) is forgotten too, but the call may have run there. A
/// call marked idempotent ([`Request::set_idempotent`], as generated
/// clients do for `NO_SIDE_EFFECTS` and `IDEMPOTENT` methods) is sent again
/// on another server once, as a redirect is (its whole request kept, one of
/// [`max_redirects`](Self::max_redirects)); a second loss fails it, as any
/// other call fails `UNAVAILABLE`. An attempt its retry policy then makes
/// tries the other servers first, then its own. A server cut off without
/// its connections closing is found only by keep-alive
/// ([`Endpoint::http2_keep_alive_interval`]); until then its calls wait.
///
/// Every server's connections take `endpoint`'s settings, with the
/// server's own address in place of its host and port (its
/// [`origin`](Endpoint::origin), if set, stays). Redirects are
/// followed only for an endpoint that dials TCP itself (not over a Unix
/// socket, in process, or with a connector of your own).
///
/// # Slots
///
/// A server that routes calls names the slot that owns a call's key in the
/// `compio-owner-slot` response header; the channel remembers it per key,
/// in a bounded LRU cache ([`hint_memory`](Self::hint_memory)), newest hint
/// first.
///
/// A call whose key has a known owner slot goes on a connection steered to
/// that slot: a TCP connection to the key's server that opens with
/// `CONNECT slot-K`, which the server serves on slot K, so the call runs
/// where it arrives. Until that connection is ready, the call goes on the
/// server's ordinary connection, and the server hands it to the owner slot:
/// a call never waits for a steered connection. A slot whose steered
/// connection fails is backed off, as any connection is, and its calls take
/// the ordinary connection meanwhile; so do calls for a slot the server
/// says it doesn't have, and calls without a key. A call that finds its
/// steered connection broken before it was sent goes on the ordinary
/// connection. A missing or stale hint never fails a call: at worst the
/// server hands the call on, and its answer corrects the hint.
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
/// call for its slot comes. The ordinary connections keep `endpoint`'s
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
/// Like [`Channel`](super::Channel), it is cheap to clone and `!Send`: make
/// one per client slot. Each channel learns on its own; clones share what
/// they learned.
///
/// ```no_run
/// use grpc_compio::client::{SlotAwareChannel, Endpoint};
/// use grpc_compio::routing::{Route, RouteKey, RouteRequest};
///
/// let channel = SlotAwareChannel::new(Endpoint::from_static("http://10.0.0.1:50051"))
///     .seeds(["10.0.0.2:50051".parse().unwrap(), "10.0.0.3:50051".parse().unwrap()])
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
    /// The interceptors every call goes through, outermost first.
    interceptors: ClientInterceptors,
    /// The endpoint's observers: they see each call once, before the
    /// interceptors, whichever connection takes it (the channels underneath
    /// observe nothing).
    observers: ClientObservers,
}

/// What every clone of a channel shares. Its one owner is the channel:
/// only the channel's own methods (and the redirects its calls follow)
/// touch it, briefly and never across an await.
struct Shared {
    /// This, for the redirects its connections follow.
    me: Weak<Shared>,
    /// Every server's settings.
    endpoint: Endpoint,
    /// The endpoint's concurrency and rate limits, over every connection
    /// (the channels underneath have none).
    limits: CallLimits,
    /// The servers it knows: `endpoint`'s first, then the seeds, then the
    /// ones redirects named.
    servers: RefCell<Servers>,
    /// The owner slots calls heard, per key, with their server.
    hints: RefCell<HintCache<Owner>>,
    /// The servers redirects placed keys on.
    ranges: RefCell<RangeCache>,
    /// Hints calls heard, on their way into `hints`.
    heard: Rc<Queue<Heard>>,
    /// The seed tried first, for a call whose key has no known server: the
    /// last one that took a call.
    preferred: Cell<ServerId>,
    /// `shutdown` ran.
    shut: Cell<bool>,
    /// How long each steered connection stays open with no streams.
    steered_idle: Cell<Duration>,
    max_redirects: Cell<u32>,
}

/// The owner slot of a key, on the server that named it.
#[derive(Debug, Clone, Copy)]
struct Owner {
    server: ServerId,
    slot: SlotId,
}

impl fmt::Debug for SlotAwareChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shared = &self.shared;
        let hints = shared.hints.borrow();
        let ranges = shared.ranges.borrow();
        let servers = shared.servers.borrow();
        f.debug_struct("SlotAwareChannel")
            .field("uri", shared.endpoint.uri())
            .field("route_by", &self.router.is_some())
            .field("to_slot", &self.slot)
            .field("servers", &servers.len())
            .field("seeds", &servers.seeds())
            .field("ranges", &ranges.len())
            .field("range_memory", &(ranges.capacity() * BYTES_PER_RANGE))
            .field("hints", &hints.len())
            .field("hint_memory", &(hints.capacity() * BYTES_PER_HINT))
            .field("steered_slots", &servers.steered_slots())
            .finish()
    }
}

impl SlotAwareChannel {
    /// A channel to the server at `endpoint`, whose settings its
    /// connections to every server take. Nothing is dialed until the first
    /// call. Without [`route_by`](Self::route_by) it finds no keys, and
    /// works as a plain [`Channel`](super::Channel) that follows redirects.
    pub fn new(endpoint: Endpoint) -> Self {
        let observers = ClientObservers::from_endpoint(endpoint.observers_value());
        let limits = endpoint.call_limits();
        let endpoint = endpoint.without_observers().without_limits();
        let shared = Rc::new_cyclic(|me: &Weak<Shared>| {
            let follow: Weak<dyn super::redirect::Follow> = me.clone();
            Shared {
                me: me.clone(),
                limits,
                servers: RefCell::new(Servers::new(&endpoint, follow)),
                endpoint,
                hints: RefCell::new(HintCache::default()),
                ranges: RefCell::new(RangeCache::default()),
                heard: Rc::default(),
                preferred: Cell::new(HOME),
                shut: Cell::new(false),
                steered_idle: Cell::new(STEERED_IDLE),
                max_redirects: Cell::new(DEFAULT_MAX_REDIRECTS),
            }
        });
        SlotAwareChannel {
            shared,
            router: None,
            slot: None,
            interceptors: ClientInterceptors::default(),
            observers,
        }
    }

    /// Adds servers to send calls to while the channel knows no better:
    /// each `host:port`, dialed with the endpoint's settings when a call
    /// first needs it. A call whose key has no known server goes to the
    /// first seed that answers, `endpoint`'s server first; the servers'
    /// redirects take it on from there. Set them before cloning.
    pub fn seeds(self, seeds: impl IntoIterator<Item = Authority>) -> Self {
        {
            let shared = &self.shared;
            let mut servers = shared.servers.borrow_mut();
            for seed in seeds {
                servers.add_seed(&shared.endpoint, &seed, shared.follow_handle());
            }
        }
        self
    }

    /// The most redirects one attempt of a call follows (default 3); the
    /// next reaches the application as the `UNAVAILABLE` it is. `0`
    /// follows none: the channel then doesn't tell servers it follows
    /// redirects (`grpc-compio-redirect`).
    pub fn max_redirects(self, max: u32) -> Self {
        self.shared.max_redirects.set(max);
        self
    }

    /// Finds each call's key with `router`: the same [`Router`] the servers
    /// route by. A call routed [`Route::Here`](crate::routing::Route::Here)
    /// or [`Route::Reject`](crate::routing::Route::Reject) has no key; it
    /// goes on a seed's ordinary connection, and the server decides. The
    /// router reads the endpoint's authority as the call's
    /// ([`RouteRequest::authority`](crate::routing::RouteRequest::authority)).
    ///
    /// The channel runs the router when it opens a call, before any message
    /// goes out. A router that answers
    /// [`Route::ReadMessage`](crate::routing::Route::ReadMessage) is asked
    /// again with the call's message
    /// ([`RouteRequest::message`](crate::routing::RouteRequest::message)),
    /// as on a server, for a unary or server-streaming call made through
    /// [`Grpc`](super::Grpc) (as generated clients make them), so such calls
    /// go straight to their key's server too. A client- or bidi-streaming
    /// call has no message yet when it opens: it has no key here, goes to a
    /// seed, and the server reads its message and routes it, redirecting it
    /// if need be; it learns nothing from the owner slot its response
    /// names, as the channel never knew its key.
    pub fn route_by(mut self, router: impl Router) -> Self {
        self.router = Some(Rc::new(move |req: &crate::routing::RouteRequest<'_>| {
            router.route(req)
        }));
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

    /// Bounds the memory the ranges redirects named take to about `bytes`
    /// (default 8 MiB): each range (or single key) counts as 128 bytes, so
    /// the default remembers 65,536. Past the bound the least recently used
    /// range is forgotten first; under 128 bytes remembers none. A
    /// forgotten range costs a redirect once, then is learned again. Per
    /// channel, as [`hint_memory`](Self::hint_memory).
    pub fn range_memory(self, bytes: usize) -> Self {
        self.shared
            .ranges
            .borrow_mut()
            .set_capacity(bytes / BYTES_PER_RANGE);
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

    /// This channel, with every call going through `interceptor`, after the
    /// interceptors added before it: the first added is the outermost.
    /// Interceptors run on the calling slot, before the channel's router. See
    /// [`ClientInterceptor`](crate::service::ClientInterceptor) and
    /// [`Channel::interceptor`](super::Channel::interceptor).
    pub fn interceptor(mut self, interceptor: impl crate::service::ClientInterceptor) -> Self {
        self.interceptors.push(interceptor);
        self
    }

    /// The old name of [`interceptor`](Self::interceptor).
    #[deprecated(since = "0.14.0", note = "renamed to `interceptor`")]
    pub fn layer(self, layer: impl crate::service::ClientInterceptor) -> Self {
        self.interceptor(layer)
    }

    /// A test knob, not stable API: the slot the server last said owns
    /// `key`, if the channel remembers one. It may change or go away in any
    /// release.
    #[doc(hidden)]
    pub fn cached_slot(&self, key: RouteKey) -> Option<SlotId> {
        let shared = &self.shared;
        shared.learn();
        shared.hints.borrow().peek(key).map(|owner| owner.slot)
    }

    /// A cheap handle that sends every call on the connection steered to
    /// server slot `slot` of the server its key lives on (as far as the
    /// channel knows; a seed for a call without a key), whatever the hints
    /// say: for an application that knows which slot owns what from an
    /// assignment table of its own. Use it as any channel
    /// (`MyClient::new(channel.to_slot(slot))`). A server that redirects
    /// such a call still has it followed.
    ///
    /// The handle shares this channel's connections, hints, interceptors and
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
    /// [`Channel::shutdown`](super::Channel::shutdown): calls in flight and
    /// every later call end with `Cancelled`, on the ordinary and the
    /// steered connections of every server alike (each server's steered
    /// ones in slot order).
    pub fn shutdown(&self) {
        let shared = &self.shared;
        if shared.shut.replace(true) {
            return;
        }
        shared.servers.borrow().shutdown();
    }

    /// Opens a call past the interceptors.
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
        let deadline = |request: &Request<()>| self.shared.deadline_of(request);
        self.observers
            .call(path, request, deadline, |request| {
                self.call_interceptors(path, request, max_response_size)
            })
            .await
    }
}

impl SlotAwareChannel {
    /// Runs a call through the interceptors, then opens it.
    async fn call_interceptors(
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
            .admit_if_any(|| self.shared.deadline_of(&request))
            .await?;
        let stream = match self.interceptors.get() {
            None => self.open(path, request, max_response_size).await,
            Some(interceptors) => {
                ClientNext::new(interceptors, self, max_response_size)
                    .run(path, request)
                    .await
            }
        }?;
        super::limit::hold(&stream, place);
        Ok(stream)
    }
}

mod follow;
mod hints;
mod open;
mod ranges;
mod servers;

use self::hints::*;
use self::ranges::*;
use self::servers::*;

#[cfg(test)]
mod tests;
