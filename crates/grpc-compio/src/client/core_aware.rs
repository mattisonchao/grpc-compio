//! A channel that learns which server core owns each route key, from the
//! `compio-owner-core` hint on responses.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use super::hints::{HintCache, OWNER_CORE, parse_owner_core};
use super::owner::channel::shut_down;
use super::owner::queue::Queue;
use super::{CallTap, Channel, ClientStream, ConnectivityState, Endpoint, GrpcService};
use crate::metadata::MetadataMap;
use crate::routing::{CoreId, Route, RouteKey, Router};
use crate::service::{CallTarget, ClientLayers, ClientNext};
use crate::{Request, Status};

/// The channel's router, boxed.
type RouteFn = dyn Fn(&str, &MetadataMap) -> Route;

/// A channel to a server that routes calls by key (see
/// [`routing`](crate::routing)), which learns which server core owns each
/// key.
///
/// The channel runs the same [`Router`] as the server
/// ([`route_by`](Self::route_by)) on each outgoing call's path and metadata,
/// to find the call's key. A server that routes calls names the core that
/// owns a call's key in the `compio-owner-core` response header; the channel
/// remembers it per key, in a bounded LRU cache
/// ([`hint_capacity`](Self::hint_capacity)), newest hint first. The cache
/// will let calls go straight to their key's core; for now every call goes
/// on the ordinary connection to `endpoint`, and the server hands it to the
/// owner core. A missing or stale hint never fails a call: at worst the
/// server hands the call on, and its answer corrects the hint.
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
}

struct Shared {
    /// The ordinary connection, to `endpoint`.
    base: Channel,
    endpoint: Endpoint,
    /// What the channel learned. Its one owner is this channel: only the
    /// channel's own methods touch it, briefly and never across an await.
    hints: RefCell<HintCache>,
    /// Hints calls heard, on their way into `hints`.
    heard: Rc<Queue<(RouteKey, CoreId)>>,
    /// Connections to each core, at most (for steered connections).
    per_core: Cell<usize>,
    /// `shutdown` ran.
    shut: Cell<bool>,
}

impl fmt::Debug for CoreAwareChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hints = self.shared.hints.borrow();
        f.debug_struct("CoreAwareChannel")
            .field("uri", self.shared.endpoint.uri())
            .field("route_by", &self.router.is_some())
            .field("hints", &hints.len())
            .field("hint_capacity", &hints.capacity())
            .field("connections_per_core", &self.shared.per_core.get())
            .finish()
    }
}

impl CoreAwareChannel {
    /// A channel to the server at `endpoint`. Nothing is dialed until the
    /// first call. Without [`route_by`](Self::route_by) it finds no keys,
    /// and works as a plain [`Channel`].
    pub fn new(endpoint: Endpoint) -> Self {
        CoreAwareChannel {
            shared: Rc::new(Shared {
                base: endpoint.connect_lazy(),
                endpoint,
                hints: RefCell::new(HintCache::default()),
                heard: Rc::default(),
                per_core: Cell::new(1),
                shut: Cell::new(false),
            }),
            router: None,
            layers: ClientLayers::default(),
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

    /// Keeps up to `n` connections to each server core (default 1; at most
    /// [`Endpoint::MAX_CONNECTIONS_PER_ADDRESS`], and 0 counts as 1).
    ///
    /// It applies to the connections the channel opens to a core it learned
    /// about. Until the channel opens such connections, every call goes on
    /// the ordinary connection and this setting has no effect.
    pub fn connections_per_core(self, n: usize) -> Self {
        self.shared
            .per_core
            .set(n.clamp(1, Endpoint::MAX_CONNECTIONS_PER_ADDRESS));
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
    /// `Cancelled`.
    pub fn shutdown(&self) {
        let shared = &self.shared;
        if shared.shut.replace(true) {
            return;
        }
        shared.base.shutdown();
    }

    /// Opens a call past the layers.
    async fn open(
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
        let stream = shared
            .connection(core)
            .call(path, request, max_response_size)
            .await?;
        if let Some(key) = key {
            stream.tap(HintTap {
                key,
                heard: shared.heard.clone(),
                headers_seen: Cell::new(false),
            });
        }
        Ok(stream)
    }
}

impl Shared {
    /// Moves the hints calls heard into the cache.
    fn learn(&self) {
        let mut hints = self.hints.borrow_mut();
        self.heard.drain_with(|(key, core)| hints.insert(key, core));
    }

    /// The core the cache says owns `key`, counting the read as a use.
    fn hinted(&self, key: RouteKey) -> Option<CoreId> {
        self.learn();
        self.hints.borrow_mut().get(key)
    }

    /// The connection for a call whose key `core` owns, as far as the
    /// channel knows (`None`: no key, or no hint yet).
    ///
    /// Every call takes the ordinary connection for now. Connections
    /// steered to one core (up to `per_core` of them) will be picked here.
    pub(crate) fn connection(&self, core: Option<CoreId>) -> &Channel {
        let _ = core;
        &self.base
    }
}

/// Hears a call's `compio-owner-core` hint: in its response headers, or in
/// its Trailers-Only response. Never in trailers that follow headers.
struct HintTap {
    key: RouteKey,
    heard: Rc<Queue<(RouteKey, CoreId)>>,
    headers_seen: Cell<bool>,
}

impl HintTap {
    fn hear(&self, metadata: &MetadataMap) {
        if let Some(core) = metadata
            .get(OWNER_CORE)
            .and_then(|value| parse_owner_core(value.as_encoded_bytes()))
        {
            self.heard.push((self.key, core));
        }
    }
}

impl CallTap for HintTap {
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
        match self.layers.get() {
            None => self.open(path, request, max_response_size).await,
            Some(layers) => {
                ClientNext::new(layers, self, max_response_size)
                    .run(path, request)
                    .await
            }
        }
    }
}
