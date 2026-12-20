use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::future::poll_fn;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use grpc_compio::Code;
use grpc_compio::client::{Channel, ChildChannelConfig, Endpoint};
use grpc_compio::metrics::MetricsScope;
use grpc_compio::rt;
use grpc_compio::transport::{ClientTlsConfig, PemFileWatcher};

use super::XdsError;
use super::metrics::DriverMetrics;
use super::state::ResourceDump;
use super::state::{AdsState, BackoffConfig, Config, DataErrorPolicy, Event, WatcherId};
use super::{Command, DumpReply, ResourceWatch, Shared, WatchSlot, XdsClientBuilder, run_driver};
use crate::bootstrap::{Bootstrap, ChannelCreds, Node, ServerConfig};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::resource::{DecodeContext, XdsResource};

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

/// The xDS client of one core. Cloning it is cheap and shares the
/// connections and cache.
#[derive(Clone)]
pub struct XdsClient {
    pub(super) inner: Rc<Inner>,
}

impl fmt::Debug for XdsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("XdsClient")
            .field("servers", &self.inner.bootstrap.servers)
            .finish_non_exhaustive()
    }
}

pub(super) struct Inner {
    pub(super) bootstrap: Bootstrap,
    pub(super) node: core_pb::Node,
    pub(super) decode: DecodeContext,
    pub(super) does_not_exist_timeout: Duration,
    pub(super) initial_backoff: Duration,
    /// One driver per server list (an authority's, or the default),
    /// started on first use.
    pub(super) servers: RefCell<BTreeMap<Vec<ServerConfig>, Server>>,
    pub(super) next_watcher: Cell<WatcherId>,
    /// Where it records its metrics.
    pub(super) metrics: MetricsScope,
    /// The settings of the channels it opens (gRFC A110).
    pub(super) child_channels: Option<ChildChannelConfig>,
}

pub(super) struct Server {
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
            experiments: None,
            child_channels: None,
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
    /// The experiment guards in force.
    pub(crate) fn experiments(&self) -> crate::resource::experiments::Experiments {
        self.inner.decode.experiments
    }

    pub(crate) fn node_pb(&self) -> &core_pb::Node {
        &self.inner.node
    }

    /// The bootstrap the client was built from.
    pub fn bootstrap(&self) -> &Bootstrap {
        &self.inner.bootstrap
    }

    /// The settings for the channels the client opens (gRFC A110), as
    /// [`XdsClientBuilder::child_channel_config`] gave them. Components
    /// that open channels of their own for the client's parent (as gRFC
    /// A102's side channels) start them from
    /// [`ChildChannelConfig::endpoint`].
    pub fn child_channel_config(&self) -> Option<&ChildChannelConfig> {
        self.inner.child_channels.as_ref()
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
                slot.push(Event::Error(XdsError::new(Code::Unavailable, msg)));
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
        let a88 = self.inner.decode.experiments.data_error_handling;
        let config = Config {
            node: self.inner.node.clone(),
            data_errors: servers
                .iter()
                .map(|s| DataErrorPolicy::new(s, a88))
                .collect(),
            trusted_xds_server: servers
                .iter()
                .map(ServerConfig::is_trusted_xds_server)
                .collect(),
            does_not_exist_timeout: self.inner.does_not_exist_timeout,
            decode: self.inner.decode.clone(),
            backoff: BackoffConfig {
                initial: self.inner.initial_backoff,
                ..BackoffConfig::default()
            },
        };
        let children = self.inner.child_channels.as_ref();
        let channels = servers
            .iter()
            .map(|s| channel_for(s, children))
            .collect::<Result<Vec<_>, _>>()?;
        let metrics = DriverMetrics::new(
            self.inner.metrics.clone(),
            servers.iter().map(|s| s.server_uri.clone()).collect(),
        );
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

/// The channel to `server`, with its channel credentials, and with the
/// child channel settings `children` (gRFC A110) applied first, so the
/// server's URI and credentials win.
///
/// # Errors
///
/// When its TLS credentials can't be set up: a file that can't be read,
/// a key that isn't the certificate's.
pub(crate) fn channel_for(
    server: &ServerConfig,
    children: Option<&ChildChannelConfig>,
) -> Result<Channel, String> {
    let child = |endpoint: Endpoint| match children {
        Some(children) => children.apply(endpoint),
        None => endpoint,
    };
    let uri = server
        .server_uri
        .strip_prefix("dns:///")
        .unwrap_or(&server.server_uri);
    match &server.channel_creds {
        ChannelCreds::Insecure => {
            // A malformed URI fails every call on the channel instead.
            let endpoint = Endpoint::from_shared(format!("http://{uri}"))
                .unwrap_or_else(|_| Endpoint::from_static("http://invalid.invalid:1"));
            Ok(child(endpoint).connect_lazy())
        }
        ChannelCreds::Tls(creds) => {
            let failed = |e: &dyn std::fmt::Display| {
                format!(
                    "xDS server {:?}: TLS channel credentials: {e}",
                    server.server_uri
                )
            };
            let mut tls = ClientTlsConfig::new();
            if creds.ca_certificate_file.is_some() || creds.certificate_file.is_some() {
                let mut watcher =
                    PemFileWatcher::builder().refresh_interval(creds.refresh_interval);
                if let Some(ca) = &creds.ca_certificate_file {
                    watcher = watcher.roots(ca);
                }
                if let (Some(cert), Some(key)) = (&creds.certificate_file, &creds.private_key_file)
                {
                    watcher = watcher.identity(cert, key);
                }
                let watcher = watcher.build().map_err(|e| failed(&e))?;
                tls = tls.certificate_provider(Arc::new(watcher));
            }
            let endpoint = Endpoint::from_shared(format!("https://{uri}"))
                .or_else(|_| Endpoint::from_shared("https://invalid.invalid:1".to_owned()))
                .map_err(|e| failed(&e))?;
            Ok(child(endpoint)
                .tls_config(tls)
                .map_err(|e| failed(&e))?
                .connect_lazy())
        }
    }
}

/// The bootstrap node as sent to the server, with our user agent and
/// client features.
pub(super) fn node_pb(node: &Node) -> core_pb::Node {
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
