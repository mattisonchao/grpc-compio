//! Load balancing: policies that choose which servers to connect to, and
//! pickers that choose the connection each call takes.
//!
//! The channel's owner keeps one subchannel per address it resolves, and
//! runs a policy over them: a sans-IO state machine (see [`policies`]) that
//! asks to connect subchannels and publishes a picker. Policies come from
//! gRPC service config (`loadBalancingConfig`), through a registry of every
//! policy grpc-compio has.

pub mod policies;

use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;

use http::Uri;

use self::policies::{LbConfig, Registry};
use super::service_config::{ServiceConfig, ServiceConfigError};
use super::subchannel::SubchannelHandle;
use crate::Status;
use crate::metadata::MetadataMap;

/// What a subchannel connects to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Target {
    /// The addresses of a resolved endpoint, raced with Happy Eyeballs
    /// with the channel's template endpoint.
    Addresses(Rc<[SocketAddr]>),
    /// One of the endpoints of `Channel::balance_list`, by index.
    Endpoint(usize),
}

impl Target {
    /// What ring_hash and random_subsetting hash it by when the resolver
    /// gives no key: the first address as `ip:port`, or `endpoint-<index>`
    /// for a listed endpoint.
    pub(crate) fn hash_key(&self) -> String {
        match self {
            Target::Addresses(addresses) => addresses
                .first()
                .map(ToString::to_string)
                .unwrap_or_default(),
            Target::Endpoint(i) => format!("endpoint-{i}"),
        }
    }

    /// What identifies the endpoint across resolver updates: its set of
    /// addresses, in any order (gRFC A61).
    pub(crate) fn identity(&self) -> Target {
        match self {
            Target::Addresses(addresses) => {
                let mut sorted = addresses.to_vec();
                sorted.sort_unstable();
                Target::Addresses(sorted.into())
            }
            Target::Endpoint(i) => Target::Endpoint(*i),
        }
    }
}

/// Names a subchannel of one balanced channel. It is also the endpoint id
/// its policy knows it by.
pub(crate) type SubchannelId = u64;

/// The connectivity state of a subchannel, as gRPC's.
#[derive(Debug, Clone)]
pub(crate) enum SubchannelState {
    /// Not connected; connects when asked.
    Idle,
    Connecting,
    Ready,
    /// The last dial failed. It goes back to `Idle` once its backoff is over.
    TransientFailure(Status),
}

/// How a balanced channel spreads calls across the addresses it resolves.
///
/// Besides the two common policies, any policy gRPC's service config can
/// name is available from its JSON ([`Policy::from_json`],
/// [`Policy::from_service_config`]): `pick_first`, `round_robin`,
/// `weighted_round_robin`, `ring_hash_experimental`,
/// `least_request_experimental`, `outlier_detection_experimental`,
/// `priority_experimental`, `weighted_target_experimental` and
/// `random_subsetting_experimental`.
#[derive(Clone, Default)]
#[non_exhaustive]
pub enum Policy {
    /// gRPC's default: one connection, to the first address that works,
    /// moving on to the next when it fails. Every call takes it.
    #[default]
    PickFirst,
    /// A connection to every address; calls take the ready ones in turn.
    /// Connections that fail back off and leave the rotation until they
    /// connect again.
    RoundRobin,
    /// A connection to every address, as `RoundRobin`, with a custom
    /// [`Picker`] choosing among the ready ones.
    Custom(Rc<dyn Picker>),
    /// A policy from a `loadBalancingConfig`.
    Configured(ConfiguredPolicy),
}

/// A policy parsed from a service config's `loadBalancingConfig`.
#[derive(Clone)]
pub struct ConfiguredPolicy {
    config: Rc<dyn LbConfig>,
}

impl ConfiguredPolicy {
    /// The policy's name, as in the config: the first entry of the list
    /// that grpc-compio knows.
    pub fn name(&self) -> &str {
        self.config.name()
    }
}

impl fmt::Debug for ConfiguredPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.config, f)
    }
}

impl Policy {
    /// Connects to every address, as `RoundRobin`, and lets `picker` choose
    /// the connection of each call.
    pub fn custom(picker: impl Picker) -> Self {
        Policy::Custom(Rc::new(picker))
    }

    /// Whether the policy checks the health of its addresses (gRFC A17):
    /// every policy but `pick_first`.
    pub(crate) fn checks_health(&self) -> bool {
        match self {
            Policy::PickFirst => false,
            Policy::Configured(configured) => configured.name() != "pick_first",
            _ => true,
        }
    }

    /// The policy of a `loadBalancingConfig` list, in JSON: the first entry
    /// whose policy grpc-compio knows. Its config is validated as gRPC does.
    ///
    /// ```
    /// use grpc_compio::client::Policy;
    ///
    /// let policy = Policy::from_json(r#"[
    ///     {"some_unknown_policy": {}},
    ///     {"ring_hash_experimental": {"minRingSize": 64, "maxRingSize": 256}}
    /// ]"#)?;
    /// let Policy::Configured(configured) = &policy else { unreachable!() };
    /// assert_eq!(configured.name(), "ring_hash_experimental");
    /// # Ok::<(), grpc_compio::client::service_config::ServiceConfigError>(())
    /// ```
    pub fn from_json(load_balancing_config: &str) -> Result<Self, ServiceConfigError> {
        Self::from_json_with(&Registry::default(), load_balancing_config)
    }

    /// As [`from_json`](Self::from_json), with the policies of `registry`.
    pub fn from_json_with(
        registry: &Registry,
        load_balancing_config: &str,
    ) -> Result<Self, ServiceConfigError> {
        let config = registry.parse_json(load_balancing_config)?;
        Ok(Policy::Configured(ConfiguredPolicy { config }))
    }

    /// A policy from a config built by hand (or by another crate's code).
    pub fn from_config(config: Rc<dyn LbConfig>) -> Self {
        Policy::Configured(ConfiguredPolicy { config })
    }

    /// The policy a service config selects: its `loadBalancingConfig`, or
    /// the deprecated `loadBalancingPolicy`; [`Policy::PickFirst`] when it
    /// names none.
    pub fn from_service_config(config: &ServiceConfig) -> Result<Self, ServiceConfigError> {
        Self::from_service_config_with(&Registry::default(), config)
    }

    /// As [`from_service_config`](Self::from_service_config), with the
    /// policies of `registry`.
    pub fn from_service_config_with(
        registry: &Registry,
        config: &ServiceConfig,
    ) -> Result<Self, ServiceConfigError> {
        Ok(match registry.select(config)? {
            Some(config) => Policy::Configured(ConfiguredPolicy { config }),
            None => Policy::PickFirst,
        })
    }

    /// The config the channel's policy is built from, and the custom
    /// picker, if any.
    pub(crate) fn config(&self) -> (Rc<dyn LbConfig>, Option<Rc<dyn Picker>>) {
        let registry = Registry::default();
        let named = |name: &str| {
            registry
                .parse(&serde_json::from_str(&format!(r#"[{{"{name}": {{}}}}]"#)).expect("JSON"))
                .expect("a built-in policy")
        };
        match self {
            Policy::PickFirst => (named("pick_first"), None),
            Policy::RoundRobin => (named("round_robin"), None),
            Policy::Custom(picker) => (named("round_robin"), Some(picker.clone())),
            Policy::Configured(configured) => (configured.config.clone(), None),
        }
    }
}

impl fmt::Debug for Policy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Policy::PickFirst => f.write_str("PickFirst"),
            Policy::RoundRobin => f.write_str("RoundRobin"),
            Policy::Custom(_) => f.write_str("Custom(..)"),
            Policy::Configured(c) => write!(f, "Configured({})", c.name()),
        }
    }
}

/// Chooses the connection of each call among the ready ones, for
/// [`Policy::custom`].
///
/// It runs on the call path of one core, so it takes `&self`: keep any
/// state in a `Cell`.
///
/// ```
/// use grpc_compio::client::{Backend, PickInfo, Picker, Policy};
///
/// /// Calls with the same `x-shard` go to the same backend while the set of
/// /// ready backends stays the same.
/// struct ByShard;
///
/// impl Picker for ByShard {
///     fn pick(&self, call: &PickInfo<'_>, ready: &[Backend]) -> usize {
///         let shard = call
///             .metadata()
///             .get("x-shard")
///             .and_then(|v| v.to_str().ok())
///             .and_then(|s| s.parse::<usize>().ok())
///             .unwrap_or(0);
///         shard % ready.len()
///     }
/// }
///
/// let policy = Policy::custom(ByShard);
/// ```
pub trait Picker: 'static {
    /// Returns the index in `ready` (never empty) of the backend for this
    /// call. An index past the end wraps around.
    fn pick(&self, call: &PickInfo<'_>, ready: &[Backend]) -> usize;
}

/// The call a [`Picker`] picks a backend for.
#[derive(Debug)]
pub struct PickInfo<'a> {
    path: &'a str,
    metadata: &'a MetadataMap,
    extensions: &'a http::Extensions,
}

impl<'a> PickInfo<'a> {
    pub(crate) fn new(
        path: &'a str,
        metadata: &'a MetadataMap,
        extensions: &'a http::Extensions,
    ) -> Self {
        PickInfo {
            path,
            metadata,
            extensions,
        }
    }

    /// The request's extensions: per-call values set by the caller or an
    /// interceptor.
    pub fn extensions(&self) -> &'a http::Extensions {
        self.extensions
    }

    /// The method: `/package.Service/Method`.
    pub fn path(&self) -> &'a str {
        self.path
    }

    /// The call's metadata.
    pub fn metadata(&self) -> &'a MetadataMap {
        self.metadata
    }
}

/// A ready connection a [`Picker`] can choose.
#[derive(Clone)]
pub struct Backend {
    uri: Uri,
    address: Option<SocketAddr>,
    pub(crate) subchannel: Rc<SubchannelHandle>,
}

impl Backend {
    pub(crate) fn new(
        uri: Uri,
        address: Option<SocketAddr>,
        subchannel: Rc<SubchannelHandle>,
    ) -> Self {
        Backend {
            uri,
            address,
            subchannel,
        }
    }

    /// The URI of the endpoint the connection was made with. Backends from
    /// one resolver share it.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// The address the resolver found for this backend, if it came from a
    /// resolver.
    pub fn address(&self) -> Option<SocketAddr> {
        self.address
    }
}

impl fmt::Debug for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backend")
            .field("uri", &self.uri)
            .field("address", &self.address)
            .finish()
    }
}
