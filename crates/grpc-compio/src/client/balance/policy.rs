use std::fmt;
use std::rc::Rc;

use super::super::service_config::{ServiceConfig, ServiceConfigError};
use super::Picker;
use super::policies::{LbConfig, Registry};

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
    /// use grpc_compio::client::lb::Policy;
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
