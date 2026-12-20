//! The xDS client: watches resources on the management servers of a
//! bootstrap, over ADS.
//!
//! An [`XdsClient`] lives on one core (it is `!Send`). Each management
//! server gets one ADS stream, run by a driver task that owns the protocol
//! state (subscriptions, cache, versions and nonces, timers). Watches are
//! cheap handles that receive [`WatchUpdate`]s; dropping the last watch of
//! a resource unsubscribes it.
//!
//! ```no_run
//! use grpc_compio_xds::bootstrap::Bootstrap;
//! use grpc_compio_xds::client::{WatchUpdate, XdsClient};
//! use grpc_compio_xds::resource::Listener;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let client = XdsClient::new(Bootstrap::from_env()?);
//! let mut watch = client.watch::<Listener>("example.com");
//! while let Some(update) = watch.next().await {
//!     match update {
//!         WatchUpdate::Resource(listener) => println!("{listener:?}"),
//!         WatchUpdate::DoesNotExist => println!("no such listener"),
//!         WatchUpdate::Error(e) => println!("xDS error: {e}"),
//!         _ => {}
//!     }
//! }
//! # Ok(())
//! # }
//! ```

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::future::poll_fn;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_core::Stream;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::metrics::{MetricsRecorder, MetricsScope};
use grpc_compio::rt;

use crate::bootstrap::{Bootstrap, ChannelCreds, Node, ServerConfig};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::service::discovery::v3::aggregated_discovery_service_client::AggregatedDiscoveryServiceClient;
use crate::pb::envoy::service::discovery::v3::{DiscoveryRequest, DiscoveryResponse};
use crate::resource::{DecodeContext, ResourceType, XdsResource};

mod metrics;
mod state;

use metrics::{DriverMetrics, RecorderSetting};
use state::{Action, AdsState, BackoffConfig, Config, Event, WatcherId};
pub use state::{ResourceDump, ResourceStatus};

/// How long a subscribed resource may go unanswered before it is reported
/// as not existing (gRFC A27). The time counts from when its subscription
/// reached the management server, not while the client is still connecting
/// (gRFC A57).
pub const DEFAULT_DOES_NOT_EXIST_TIMEOUT: Duration = Duration::from_secs(15);

/// Client features sent in the node.
const CLIENT_FEATURES: [&str; 2] = [
    "envoy.lb.does_not_support_overprovisioning",
    "xds.config.resource-in-sotw",
];

/// An error a watcher is told about. The last good resource, if any, stays
/// valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct XdsError(pub(crate) Rc<str>);

impl XdsError {
    /// The message.
    pub fn message(&self) -> &str {
        &self.0
    }
}

/// What a watch receives.
#[derive(Debug)]
#[non_exhaustive]
pub enum WatchUpdate<T> {
    /// A new or changed resource.
    Resource(Rc<T>),
    /// The resource does not exist: the server never sent it in time, or
    /// deleted it.
    DoesNotExist,
    /// The server sent an invalid version, or the management server could
    /// not be reached (the stream failed before any response, with the
    /// reason). A resource received earlier stays valid. A stream that ends
    /// after a response is not an error: the client reconnects quietly.
    Error(XdsError),
}

/// Settings for an [`XdsClient`].
#[derive(Debug, Clone)]
pub struct XdsClientBuilder {
    bootstrap: Bootstrap,
    does_not_exist_timeout: Duration,
    initial_backoff: Duration,
    metrics: Option<RecorderSetting>,
}

impl XdsClientBuilder {
    /// How long a subscribed resource may go unanswered before watchers are
    /// told it does not exist. Defaults to
    /// [`DEFAULT_DOES_NOT_EXIST_TIMEOUT`].
    pub fn does_not_exist_timeout(mut self, timeout: Duration) -> Self {
        self.does_not_exist_timeout = timeout;
        self
    }

    /// The first reconnect delay after a stream fails without a response.
    /// Defaults to one second; it grows by 1.6 per failure, up to two
    /// minutes.
    pub fn initial_reconnect_backoff(mut self, backoff: Duration) -> Self {
        self.initial_backoff = backoff;
        self
    }

    /// Records gRFC A78's xDS client metrics into `recorder`
    /// (`grpc.xds_client.connected`, `server_failure`,
    /// `resource_updates_valid`, `resource_updates_invalid` and the
    /// `resources` gauge; see [`grpc_compio::metrics`]), with `grpc.target`
    /// set to `target`: the channel target the client serves, as
    /// `xds:///service`, or `#server` for an xDS-enabled server's client.
    ///
    /// The client of each core records its own view: gauges report the
    /// latest value of any core, which agree as long as the cores watch the
    /// same resources.
    pub fn metrics_recorder(
        mut self,
        recorder: Arc<dyn MetricsRecorder>,
        target: impl Into<String>,
    ) -> Self {
        self.metrics = Some(RecorderSetting {
            recorder,
            target: Arc::from(target.into()),
        });
        self
    }

    /// Builds the client. No connection is made until the first watch.
    pub fn build(self) -> XdsClient {
        let metrics = match &self.metrics {
            Some(m) => MetricsScope::new(m.recorder.clone(), &m.target),
            None => MetricsScope::disabled(),
        };
        XdsClient {
            inner: Rc::new(Inner {
                metrics,
                node: node_pb(&self.bootstrap.node),
                decode: DecodeContext {
                    certificate_providers: self
                        .bootstrap
                        .certificate_providers
                        .keys()
                        .cloned()
                        .collect(),
                    trusted_xds_server: false,
                },
                bootstrap: self.bootstrap,
                does_not_exist_timeout: self.does_not_exist_timeout,
                initial_backoff: self.initial_backoff,
                servers: RefCell::new(BTreeMap::new()),
                next_watcher: Cell::new(1),
            }),
        }
    }
}

/// The xDS client of one core. Cloning it is cheap and shares the
/// connections and cache.
#[derive(Clone)]
pub struct XdsClient {
    inner: Rc<Inner>,
}

impl fmt::Debug for XdsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("XdsClient")
            .field("servers", &self.inner.bootstrap.servers)
            .finish_non_exhaustive()
    }
}

struct Inner {
    bootstrap: Bootstrap,
    node: core_pb::Node,
    decode: DecodeContext,
    does_not_exist_timeout: Duration,
    initial_backoff: Duration,
    /// One driver per server list (an authority's, or the default),
    /// started on first use.
    servers: RefCell<BTreeMap<Vec<ServerConfig>, Server>>,
    next_watcher: Cell<WatcherId>,
    /// Where it records its metrics.
    metrics: MetricsScope,
}

struct Server {
    shared: Rc<Shared>,
    /// Dropping it stops the driver and its stream.
    _driver: rt::JoinHandle<()>,
}

impl XdsClient {
    /// A client for `bootstrap`, with default settings.
    pub fn new(bootstrap: Bootstrap) -> Self {
        Self::builder(bootstrap).build()
    }

    /// A builder for a client of `bootstrap`.
    pub fn builder(bootstrap: Bootstrap) -> XdsClientBuilder {
        XdsClientBuilder {
            bootstrap,
            does_not_exist_timeout: DEFAULT_DOES_NOT_EXIST_TIMEOUT,
            initial_backoff: BackoffConfig::default().initial,
            metrics: None,
        }
    }

    /// Every resource subscribed on any server and where it stands, for
    /// CSDS.
    pub async fn dump(&self) -> Vec<ResourceDump> {
        let servers: Vec<Rc<Shared>> = self
            .inner
            .servers
            .borrow()
            .values()
            .map(|s| s.shared.clone())
            .collect();
        let mut out = Vec::new();
        for shared in servers {
            let reply = Rc::new(DumpReply::default());
            shared.command(Command::Dump(reply.clone()));
            let dump = poll_fn(|cx| match reply.value.borrow_mut().take() {
                Some(v) => Poll::Ready(v),
                None => {
                    *reply.waker.borrow_mut() = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await;
            out.extend(dump);
        }
        out
    }

    /// The node sent to the management servers.
    pub(crate) fn node_pb(&self) -> &core_pb::Node {
        &self.inner.node
    }

    /// The bootstrap the client was built from.
    pub fn bootstrap(&self) -> &Bootstrap {
        &self.inner.bootstrap
    }

    /// Watches the resource `name` of type `T`. The resource is subscribed
    /// on the server of its authority (`xdstp://authority/...` names) or on
    /// the default server.
    pub fn watch<T: XdsResource>(&self, name: &str) -> ResourceWatch<T> {
        let id = self.inner.next_watcher.get();
        self.inner.next_watcher.set(id + 1);
        let slot = Rc::new(WatchSlot::default());
        let shared = match self.server_for(name) {
            Ok(shared) => {
                shared.watchers.borrow_mut().insert(id, slot.clone());
                shared.command(Command::Watch {
                    ty: T::TYPE,
                    name: name.to_owned(),
                    id,
                });
                Some(shared)
            }
            Err(msg) => {
                slot.push(Event::Error(Rc::from(msg.as_str())));
                None
            }
        };
        ResourceWatch {
            id,
            slot,
            shared,
            _type: PhantomData,
        }
    }

    fn server_for(&self, name: &str) -> Result<Rc<Shared>, String> {
        let authority = name
            .strip_prefix("xdstp://")
            .map(|rest| rest.split('/').next().unwrap_or(""));
        let servers = self.inner.bootstrap.servers_for(authority).ok_or_else(|| {
            format!(
                "xDS authority {:?} of {name:?} is not in the bootstrap",
                authority.unwrap_or_default()
            )
        })?;
        if servers.is_empty() {
            return Err(format!("no xDS server for {name:?}"));
        }
        // One driver per server list: it falls back along the list (gRFC
        // A71).
        let servers = servers.to_vec();
        let mut map = self.inner.servers.borrow_mut();
        if let Some(s) = map.get(&servers) {
            return Ok(s.shared.clone());
        }
        let shared = Rc::new(Shared::default());
        let config = Config {
            node: self.inner.node.clone(),
            ignore_resource_deletion: servers
                .iter()
                .map(ServerConfig::ignore_resource_deletion)
                .collect(),
            trusted_xds_server: servers
                .iter()
                .map(ServerConfig::trusted_xds_server)
                .collect(),
            does_not_exist_timeout: self.inner.does_not_exist_timeout,
            decode: self.inner.decode.clone(),
            backoff: BackoffConfig {
                initial: self.inner.initial_backoff,
                ..BackoffConfig::default()
            },
        };
        let channels = servers.iter().map(channel_for).collect();
        let metrics = DriverMetrics {
            scope: self.inner.metrics.clone(),
            servers: servers.iter().map(|s| s.server_uri.clone()).collect(),
            resources: BTreeMap::new(),
        };
        let driver = rt::spawn(run_driver(
            shared.clone(),
            AdsState::new(config),
            channels,
            metrics,
        ));
        map.insert(
            servers,
            Server {
                shared: shared.clone(),
                _driver: driver,
            },
        );
        Ok(shared)
    }
}

pub(crate) fn channel_for(server: &ServerConfig) -> Channel {
    match server.channel_creds {
        ChannelCreds::Insecure => {
            let uri = server
                .server_uri
                .strip_prefix("dns:///")
                .unwrap_or(&server.server_uri);
            Endpoint::from_shared(format!("http://{uri}"))
                .map(|e| e.connect_lazy())
                // A malformed URI fails every call on the channel instead.
                .unwrap_or_else(|_| {
                    Endpoint::from_static("http://invalid.invalid:1").connect_lazy()
                })
        }
    }
}

/// The bootstrap node as sent to the server, with our user agent and
/// client features.
fn node_pb(node: &Node) -> core_pb::Node {
    core_pb::Node {
        id: node.id.clone(),
        cluster: node.cluster.clone(),
        metadata: (!node.metadata.is_empty()).then(|| json_struct(&node.metadata)),
        locality: node.locality.as_ref().map(|l| core_pb::Locality {
            region: l.region.clone(),
            zone: l.zone.clone(),
            sub_zone: l.sub_zone.clone(),
        }),
        user_agent_name: "grpc-compio".to_owned(),
        user_agent_version_type: Some(core_pb::node::UserAgentVersionType::UserAgentVersion(
            env!("CARGO_PKG_VERSION").to_owned(),
        )),
        client_features: CLIENT_FEATURES.iter().map(|s| (*s).to_owned()).collect(),
        ..Default::default()
    }
}

fn json_struct(map: &serde_json::Map<String, serde_json::Value>) -> prost_types::Struct {
    prost_types::Struct {
        fields: map
            .iter()
            .map(|(k, v)| (k.clone(), json_value(v)))
            .collect(),
    }
}

fn json_value(v: &serde_json::Value) -> prost_types::Value {
    use prost_types::value::Kind;
    use serde_json::Value as J;
    let kind = match v {
        J::Null => Kind::NullValue(0),
        J::Bool(b) => Kind::BoolValue(*b),
        J::Number(n) => Kind::NumberValue(n.as_f64().unwrap_or(0.0)),
        J::String(s) => Kind::StringValue(s.clone()),
        J::Array(a) => Kind::ListValue(prost_types::ListValue {
            values: a.iter().map(json_value).collect(),
        }),
        J::Object(o) => Kind::StructValue(json_struct(o)),
    };
    prost_types::Value { kind: Some(kind) }
}

/// A watch on one resource. Dropping it unsubscribes, once no other watch
/// on the same resource remains.
pub struct ResourceWatch<T> {
    id: WatcherId,
    slot: Rc<WatchSlot>,
    shared: Option<Rc<Shared>>,
    _type: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for ResourceWatch<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResourceWatch")
            .field("id", &self.id)
            .finish()
    }
}

impl<T: XdsResource> ResourceWatch<T> {
    /// The next update. Never `None` while the client is alive.
    pub async fn next(&mut self) -> Option<WatchUpdate<T>> {
        poll_fn(|cx| self.poll_update(cx)).await
    }

    /// Polls for the next update.
    pub fn poll_update(&mut self, cx: &mut Context<'_>) -> Poll<Option<WatchUpdate<T>>> {
        let mut q = self.slot.state.borrow_mut();
        match q.events.pop_front() {
            Some(ev) => Poll::Ready(Some(match ev {
                Event::Resource(r) => match r.downcast::<T>() {
                    Ok(r) => WatchUpdate::Resource(r),
                    // One resource type, two kinds: a server-side listener
                    // watched as a client one, or the other way round.
                    Err(_) => WatchUpdate::Error(XdsError(Rc::from(format!(
                        "the resource is not a {}",
                        std::any::type_name::<T>()
                            .rsplit("::")
                            .next()
                            .unwrap_or("resource")
                    )))),
                },
                Event::DoesNotExist => WatchUpdate::DoesNotExist,
                Event::Error(m) => WatchUpdate::Error(XdsError(m)),
            })),
            None => {
                q.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

impl<T: XdsResource> Stream for ResourceWatch<T> {
    type Item = WatchUpdate<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_update(cx)
    }
}

impl<T> Drop for ResourceWatch<T> {
    fn drop(&mut self) {
        if let Some(shared) = &self.shared {
            shared.watchers.borrow_mut().remove(&self.id);
            shared.command(Command::Unwatch { id: self.id });
        }
    }
}

#[derive(Default)]
struct WatchSlot {
    state: RefCell<SlotState>,
}

#[derive(Default)]
struct SlotState {
    events: VecDeque<Event>,
    waker: Option<Waker>,
}

impl WatchSlot {
    fn push(&self, ev: Event) {
        let mut s = self.state.borrow_mut();
        s.events.push_back(ev);
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }
}

/// What the driver is told.
enum Command {
    Watch {
        ty: ResourceType,
        name: String,
        id: WatcherId,
    },
    Unwatch {
        id: WatcherId,
    },
    /// The stream reached the server: the call is on a connection and
    /// started sending.
    Connected {
        generation: u64,
    },
    Response {
        generation: u64,
        response: DiscoveryResponse,
    },
    Closed {
        generation: u64,
        reason: String,
    },
    Dump(Rc<DumpReply>),
}

/// Where the driver puts a dump.
#[derive(Default)]
struct DumpReply {
    value: RefCell<Option<Vec<ResourceDump>>>,
    waker: RefCell<Option<Waker>>,
}

/// The driver's command queue and the watchers it delivers to.
#[derive(Default)]
struct Shared {
    commands: RefCell<VecDeque<Command>>,
    waker: RefCell<Option<Waker>>,
    watchers: RefCell<HashMap<WatcherId, Rc<WatchSlot>>>,
}

impl Shared {
    fn command(&self, c: Command) {
        self.commands.borrow_mut().push_back(c);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }

    /// Waits until a command is queued.
    async fn wait_for_command(&self) {
        poll_fn(|cx| {
            if self.commands.borrow().is_empty() {
                *self.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }
}

/// The request side of one ADS stream: the driver pushes, the call sends.
#[derive(Default)]
struct RequestQueue {
    queue: RefCell<VecDeque<DiscoveryRequest>>,
    waker: RefCell<Option<Waker>>,
}

impl RequestQueue {
    fn push(&self, r: DiscoveryRequest) {
        self.queue.borrow_mut().push_back(r);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }
}

struct RequestStream {
    queue: Rc<RequestQueue>,
    /// Told once, on the first poll, that the stream reached the server.
    connected: Option<(Rc<Shared>, u64)>,
}

impl Stream for RequestStream {
    type Item = DiscoveryRequest;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<DiscoveryRequest>> {
        let this = self.get_mut();
        // The call polls its messages only once it has a stream on a
        // connection whose server has spoken: the point from which gRFC
        // A57 runs the does-not-exist timers.
        if let Some((shared, generation)) = this.connected.take() {
            shared.command(Command::Connected { generation });
        }
        match this.queue.queue.borrow_mut().pop_front() {
            Some(r) => Poll::Ready(Some(r)),
            None => {
                *this.queue.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

/// The driver: the only code that touches the state machine.
async fn run_driver(
    shared: Rc<Shared>,
    mut state: AdsState,
    channels: Vec<Channel>,
    mut metrics: DriverMetrics,
) {
    // Per server: the request queue and task of its current stream.
    let mut streams: Vec<Option<(Rc<RequestQueue>, rt::JoinHandle<()>)>> =
        channels.iter().map(|_| None).collect();
    loop {
        let now = rt::now();
        let commands: Vec<Command> = shared.commands.borrow_mut().drain(..).collect();
        for c in commands {
            match c {
                Command::Watch { ty, name, id } => state.watch(ty, &name, id, now),
                Command::Unwatch { id } => state.unwatch(id, now),
                Command::Connected { generation } => state.on_stream_connected(generation, now),
                Command::Response {
                    generation,
                    response,
                } => state.on_response(generation, response, now),
                Command::Closed { generation, reason } => {
                    tracing::debug!(%reason, "xDS stream closed");
                    state.on_stream_closed(generation, &reason, now, rt::random_u64())
                }
                Command::Dump(reply) => {
                    *reply.value.borrow_mut() = Some(state.dump());
                    if let Some(w) = reply.waker.borrow_mut().take() {
                        w.wake();
                    }
                }
            }
        }
        state.on_timer(now);
        for action in state.take_actions() {
            match action {
                Action::StartStream { server, generation } => {
                    let q = Rc::new(RequestQueue::default());
                    // Replacing the handle cancels the previous stream.
                    let task = rt::spawn(run_stream(
                        shared.clone(),
                        channels[server].clone(),
                        generation,
                        q.clone(),
                    ));
                    streams[server] = Some((q, task));
                }
                Action::CloseStream { server } => {
                    streams[server] = None;
                }
                Action::Send { server, request } => {
                    if let Some((q, _)) = &streams[server] {
                        q.push(*request);
                    }
                }
                Action::Notify { watcher, event } => {
                    let slot = shared.watchers.borrow().get(&watcher).cloned();
                    if let Some(slot) = slot {
                        slot.push(event);
                    }
                }
                Action::Connected { server, connected } => metrics.connected(server, connected),
                Action::ResourceUpdates {
                    server,
                    ty,
                    valid,
                    invalid,
                } => metrics.resource_updates(server, ty, valid, invalid),
            }
        }
        metrics.resources(&state);
        match state.poll_timeout() {
            Some(deadline) => {
                let _ = rt::timeout_at(deadline, shared.wait_for_command()).await;
            }
            None => shared.wait_for_command().await,
        }
    }
}

/// One ADS call: forwards responses and the end of the call to the driver.
async fn run_stream(
    shared: Rc<Shared>,
    channel: Channel,
    generation: u64,
    requests: Rc<RequestQueue>,
) {
    let client = AggregatedDiscoveryServiceClient::new(channel);
    let reason = match client
        .stream_aggregated_resources(RequestStream {
            queue: requests,
            connected: Some((shared.clone(), generation)),
        })
        .await
    {
        Err(status) => status.to_string(),
        Ok(response) => {
            let mut responses = response.into_inner();
            loop {
                match responses.message().await {
                    Ok(Some(response)) => shared.command(Command::Response {
                        generation,
                        response,
                    }),
                    Ok(None) => break "the server ended the stream".to_owned(),
                    Err(status) => break status.to_string(),
                }
            }
        }
    };
    shared.command(Command::Closed { generation, reason });
}

#[cfg(test)]
mod tests;
