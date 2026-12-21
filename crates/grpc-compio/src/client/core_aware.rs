//! A channel that learns which server core owns each route key, from the
//! `compio-owner-core` hint on responses, and sends each call on a
//! connection steered to its key's owner core (`CONNECT core-K`).

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use super::endpoint::Target;
use super::hints::{HintCache, OWNER_CORE, parse_owner_core};
use super::limit::CallLimits;
use super::observe::ClientObservers;
use super::owner::channel::shut_down;
use super::owner::queue::Queue;
use super::steering::{STEERED_IDLE, SteerTo};
use super::tap::Tap;
use super::{Channel, ClientStream, ConnectivityState, Endpoint, GrpcService};
use crate::metadata::MetadataMap;
use crate::routing::{CoreId, Route, RouteKey, Router};
use crate::service::{CallTarget, ClientLayers, ClientNext};
use crate::{Code, Request, Status};

/// The channel's router, boxed.
type RouteFn = dyn Fn(&str, &MetadataMap) -> Route;

/// The most server cores a channel keeps steered connections to: a bound
/// on what hints can make it open.
const MAX_STEERED_CORES: usize = 1024;

/// A channel to a server that routes calls by key (see
/// [`routing`](crate::routing)), which learns which server core owns each
/// key and sends each call straight to it.
///
/// The channel runs the same [`Router`] as the server
/// ([`route_by`](Self::route_by)) on each outgoing call's path and metadata,
/// to find the call's key. A server that routes calls names the core that
/// owns a call's key in the `compio-owner-core` response header; the channel
/// remembers it per key, in a bounded LRU cache
/// ([`hint_capacity`](Self::hint_capacity)), newest hint first.
///
/// A call whose key has a known owner core goes on a connection steered to
/// that core: a TCP connection to `endpoint` that opens with
/// `CONNECT core-K`, which the server serves on core K, so the call runs
/// where it arrives. Until that connection is ready, the call goes on the
/// ordinary connection, and the server hands it to the owner core: a call
/// never waits for a steered connection. A core whose steered connection
/// fails is backed off, as any connection is, and its calls take the
/// ordinary connection meanwhile; so do calls for a core the server says it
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
/// it has one, with `CONNECT core-K` inside the tunnel; up to
/// [`Endpoint::max_connections_per_address`] of them per server core, the
/// next opening only when those to the core are at the server's stream
/// limit. Each closes after 30 s with no streams, and opens again when a
/// call for its core comes. The ordinary connection keeps `endpoint`'s
/// [`idle_timeout`](Endpoint::idle_timeout).
///
/// Over HTTP/3 ([`Endpoint::http3`]), a steered connection's first QUIC
/// Initial names the core in place of `CONNECT core-K`, with the same idle
/// close, backoff and limit. There is no `X-Core-Id`: when calls on a
/// connection steered to a core keep naming that core as their owner,
/// steering to it stops and the connection stays, until it idles out and a
/// later hint dials the core again. Steering needs a network
/// address: with a Unix socket, an in-process listener or a connector of
/// your own, every call takes the ordinary connection.
///
/// Like [`Channel`], it is cheap to clone and `!Send`: make one per client
/// core. Each channel learns on its own; clones share what they learned.
///
/// ```no_run
/// use grpc_compio::client::{CoreAwareChannel, Endpoint};
/// use grpc_compio::metadata::MetadataMap;
/// use grpc_compio::routing::{Route, RouteKey};
///
/// let channel = CoreAwareChannel::new(Endpoint::from_static("http://10.0.0.1:50051"))
///     .route_by(|_path: &str, metadata: &MetadataMap| {
///         match metadata.get("shard-id").and_then(|v| v.to_str().ok()?.parse::<u64>().ok()) {
///             Some(shard) => Route::Key(RouteKey::from(shard)),
///             None => Route::Here,
///         }
///     });
/// // Use it as any channel: `MyClient::new(channel.clone())`.
/// ```
#[derive(Clone)]
pub struct CoreAwareChannel {
    shared: Rc<Shared>,
    /// Finds each call's key; none routes nothing.
    router: Option<Rc<RouteFn>>,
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
    /// The channels steered to each core, made as calls for the core come.
    /// Touched only by the channel's own methods, never across an await.
    /// Ordered by core, so that what is done to each (shutting them down,
    /// dropping them) happens in the same order on every run (#176).
    steered: RefCell<BTreeMap<CoreId, Steered>>,
    /// Whether `endpoint` can be steered at all.
    steerable: bool,
    /// `shutdown` ran.
    shut: Cell<bool>,
    /// How long each steered connection stays open with no streams.
    steered_idle: Cell<Duration>,
}

/// The connections steered to one server core.
struct Steered {
    channel: Channel,
    /// What the last dial heard from the server.
    to: SteerTo,
}

/// What one keyed call heard.
struct Heard {
    key: RouteKey,
    /// The owner core its response named.
    hint: Option<CoreId>,
    /// The core whose steered connection it went on.
    steered: Option<CoreId>,
}

impl fmt::Debug for CoreAwareChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hints = self.shared.hints.borrow();
        f.debug_struct("CoreAwareChannel")
            .field("uri", self.shared.endpoint.uri())
            .field("route_by", &self.router.is_some())
            .field("hints", &hints.len())
            .field("hint_capacity", &hints.capacity())
            .field("steered_cores", &self.shared.steered.borrow().len())
            .finish()
    }
}

/// Whether connections to `endpoint` can be steered: to a network address,
/// over HTTP/2 or HTTP/3.
fn steerable(endpoint: &Endpoint) -> bool {
    // Over HTTP/3, the connection's first Initial names the core instead
    // of `CONNECT core-K`.
    matches!(endpoint.target(), Target::Tcp)
}

impl CoreAwareChannel {
    /// A channel to the server at `endpoint`. Nothing is dialed until the
    /// first call. Without [`route_by`](Self::route_by) it finds no keys,
    /// and works as a plain [`Channel`].
    pub fn new(endpoint: Endpoint) -> Self {
        let observers = ClientObservers::from_endpoint(endpoint.observers_value());
        let limits = endpoint.call_limits();
        let endpoint = endpoint.without_observers().without_limits();
        CoreAwareChannel {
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
            layers: ClientLayers::default(),
            observers,
        }
    }

    /// Finds each call's key with `router`: the same [`Router`] the server
    /// routes by. A call routed [`Route::Here`] or [`Route::Reject`] has no
    /// key; it goes on the ordinary connection, and the server decides.
    pub fn route_by(mut self, router: impl Router) -> Self {
        self.router = Some(Rc::new(move |path: &str, metadata: &MetadataMap| {
            router.route(path, metadata)
        }));
        self
    }

    /// Remembers the owner core of at most `n` keys (default 65,536),
    /// forgetting the least recently used first; 0 remembers none. A
    /// forgotten key costs a hand-off on the server once, then is learned
    /// again. Clones share the cache, so set it before cloning.
    pub fn hint_capacity(self, n: usize) -> Self {
        self.shared.hints.borrow_mut().set_capacity(n);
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
    /// on the calling core, before the channel's router. See
    /// [`ClientLayer`](crate::service::ClientLayer) and [`Channel::layer`].
    pub fn layer(mut self, layer: impl crate::service::ClientLayer) -> Self {
        self.layers.push(layer);
        self
    }

    /// Connects the ordinary connection now if it isn't yet, as
    /// [`Channel::ready`].
    pub async fn ready(&self) -> Result<(), Status> {
        if self.shared.shut.get() {
            return Err(shut_down());
        }
        self.shared.base.ready().await
    }

    /// The connectivity state of the ordinary connection, as
    /// [`Channel::state`]; with `try_to_connect`, it connects if idle.
    /// Steered connections don't change it.
    pub fn state(&self, try_to_connect: bool) -> ConnectivityState {
        self.shared.base.state(try_to_connect)
    }

    /// Waits until [`state`](Self::state) is no longer `from`, as
    /// [`Channel::wait_for_state_change`].
    pub async fn wait_for_state_change(&self, from: ConnectivityState) -> ConnectivityState {
        self.shared.base.wait_for_state_change(from).await
    }

    /// The core the server last said owns `key`, if the channel remembers
    /// one.
    pub fn cached_core(&self, key: RouteKey) -> Option<CoreId> {
        let shared = &self.shared;
        shared.learn();
        shared.hints.borrow().peek(key)
    }

    /// Shuts the channel (and its clones) down for good, as
    /// [`Channel::shutdown`]: calls in flight and every later call end with
    /// `Cancelled`, on the ordinary and the steered connections alike (the
    /// steered ones in core order).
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
            Some(router) => match router(path, request.metadata()) {
                Route::Key(key) => Some(key),
                // The server rejects or runs it where it arrives.
                _ => None,
            },
            None => None,
        };
        let core = key.and_then(|key| shared.hinted(key));
        let mut steered = None;
        let stream = match shared.connection(core) {
            Some((core, channel)) => {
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
                        steered = Some(core);
                        stream
                    }
                    Err(unsent) if unsent.status.code() == Code::Unavailable => {
                        let status = &unsent.status;
                        tracing::debug!(%core, %status, "steered connection unavailable");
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

impl Shared {
    /// Moves the hints calls heard into the cache.
    fn learn(&self) {
        let mut hints = self.hints.borrow_mut();
        let steered = self.steered.borrow();
        self.heard.drain_with(|heard| {
            if let Some(core) = heard.hint {
                hints.insert(heard.key, core);
            }
            if let Some(entry) = heard.steered.and_then(|core| steered.get(&core)) {
                entry.to.heard(heard.hint);
            }
        });
    }

    /// The core the cache says owns `key`, counting the read as a use.
    fn hinted(&self, key: RouteKey) -> Option<CoreId> {
        self.learn();
        self.hints.borrow_mut().get(key)
    }

    /// The steered connection for a call whose key `core` owns, as far as
    /// the channel knows (`None`: no key, or no hint yet), when one is
    /// ready; `None` sends the call on the ordinary connection.
    ///
    /// Without a ready one, the core's steered channel is asked to connect,
    /// in the background: a steered channel goes idle 30 s after its last
    /// call, and is backed off after a failed dial, as any channel. A core
    /// the server said it doesn't have is used no more; its idle channel
    /// dials again when a call for it comes, at most once per idle timeout,
    /// in case the server has grown.
    fn connection(&self, core: Option<CoreId>) -> Option<(CoreId, Channel)> {
        let core = core?;
        if !self.steerable {
            return None;
        }
        let mut steered = self.steered.borrow_mut();
        if !steered.contains_key(&core) && steered.len() >= MAX_STEERED_CORES {
            return None; // coverage: unreachable (untested: hints naming more than `MAX_STEERED_CORES` (1024) cores (#185))
        }
        let steered = steered.entry(core).or_insert_with(|| {
            let idle = self.steered_idle.get();
            let to = SteerTo::new(core, idle);
            let endpoint = self.endpoint.clone().idle_timeout(idle).steer(to.clone());
            Steered {
                channel: endpoint.connect_lazy(),
                to,
            }
        });
        if steered.channel.is_connected() {
            return steered
                .to
                .reaches()
                .then(|| (core, steered.channel.clone()));
        }
        // Connects an idle channel; one dialing or backing off goes on.
        steered.channel.state(true);
        None
    }
}

/// Hears a call's `compio-owner-core` hint: in its response headers, or in
/// its Trailers-Only response. Never in trailers that follow headers.
struct HintTap {
    key: RouteKey,
    /// The core whose steered connection the call went on.
    steered: Option<CoreId>,
    heard: Rc<Queue<Heard>>,
    headers_seen: Cell<bool>,
}

impl HintTap {
    fn hear(&self, metadata: &MetadataMap) {
        let hint = metadata
            .get(OWNER_CORE)
            .and_then(|value| parse_owner_core(value.as_encoded_bytes()));
        if hint.is_some() || self.steered.is_some() {
            self.heard.push(Heard {
                key: self.key,
                hint,
                steered: self.steered,
            });
        }
    }
}

impl Tap for HintTap {
    fn on_headers(&self, headers: &MetadataMap) {
        self.headers_seen.set(true);
        self.hear(headers);
    }

    fn on_trailers(&self, trailers: &MetadataMap) {
        if !self.headers_seen.get() {
            self.hear(trailers);
        }
    }
}

impl CallTarget for CoreAwareChannel {
    fn open<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
        Box::pin(CoreAwareChannel::open(
            self,
            path,
            request,
            max_response_size,
        ))
    }
}

impl GrpcService for CoreAwareChannel {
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

impl CoreAwareChannel {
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
