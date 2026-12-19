//! gRPC [service config]: per-method call settings a client applies, given
//! as JSON by the service owner (for example in DNS) or by the application.
//!
//! [`ServiceConfig::parse`] reads and validates the JSON as gRPC C++ and
//! grpc-go do, and [`ServiceConfig::method_config`] finds the settings for a
//! call by its path.
//!
//! ```
//! use std::time::Duration;
//! use grpc_compio::client::service_config::ServiceConfig;
//!
//! let config = ServiceConfig::parse(r#"{
//!     "methodConfig": [
//!         { "name": [{ "service": "echo.Echo" }], "timeout": "1.5s" },
//!         { "name": [{}], "waitForReady": true }
//!     ]
//! }"#)?;
//!
//! let echo = config.method_config("/echo.Echo/Say").unwrap();
//! assert_eq!(echo.timeout(), Some(Duration::from_millis(1500)));
//! // Other services get the default entry.
//! let other = config.method_config("/other.Service/Call").unwrap();
//! assert_eq!(other.wait_for_ready(), Some(true));
//! # Ok::<(), grpc_compio::client::service_config::ServiceConfigError>(())
//! ```
//!
//! [service config]: https://github.com/grpc/grpc/blob/master/doc/service_config.md

mod duration;
pub(crate) mod json;
mod policy;
mod retry;
mod throttle;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::time::Duration;

use serde_json::{Map, Value};

pub use self::json::ServiceConfigError;
use self::json::{Errors, field};
pub use self::policy::{
    HedgingPolicy, InvalidRetryPolicy, MAX_ATTEMPTS_LIMIT, RetryPolicy, RetryThrottling,
};
pub use self::retry::{HedgingDecision, Pushback, RetryDecision, RetryState};
pub use self::throttle::RetryThrottler;

/// A parsed and validated service config.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ServiceConfig {
    method_configs: Vec<MethodConfig>,
    /// `/service/method` and `/service/` paths, to an index in
    /// `method_configs`.
    by_path: HashMap<String, usize>,
    default: Option<usize>,
    load_balancing_config: Option<Value>,
    load_balancing_policy: Option<String>,
    retry_throttling: Option<RetryThrottling>,
    health_check_service_name: Option<String>,
}

/// The settings for the calls one `methodConfig` entry names.
///
/// Fields the entry leaves out are `None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MethodConfig {
    timeout: Option<Duration>,
    wait_for_ready: Option<bool>,
    max_request_message_bytes: Option<usize>,
    max_response_message_bytes: Option<usize>,
    // At most one of the two is set.
    retry_policy: Option<RetryPolicy>,
    hedging_policy: Option<HedgingPolicy>,
}

impl ServiceConfig {
    /// Parses and validates a service config in JSON.
    ///
    /// Unknown fields are ignored. Every invalid field is reported in the
    /// error, not only the first.
    pub fn parse(json: &str) -> Result<Self, ServiceConfigError> {
        let value: Value = serde_json::from_str(json).map_err(ServiceConfigError::json)?;
        Self::from_json(&value)
    }

    /// Validates a service config already parsed as JSON.
    pub fn from_json(value: &Value) -> Result<Self, ServiceConfigError> {
        let mut errors = Errors::default();
        let mut config = ServiceConfig::default();
        if let Some(top) = json::object(value, "", &mut errors) {
            config.read(top, &mut errors);
        }
        errors.into_result(config)
    }

    fn read(&mut self, top: &Map<String, Value>, errors: &mut Errors) {
        if let Some(lb) = json::get(top, "loadBalancingConfig")
            && json::array(lb, "loadBalancingConfig", errors).is_some()
        {
            self.load_balancing_config = Some(lb.clone());
        }
        if let Some(policy) = json::get(top, "loadBalancingPolicy") {
            self.load_balancing_policy =
                json::string(policy, "loadBalancingPolicy", errors).map(str::to_owned);
        }
        if let Some(throttling) = json::get(top, "retryThrottling") {
            self.retry_throttling =
                policy::read_retry_throttling(throttling, "retryThrottling", errors);
        }
        if let Some(health) = json::get(top, "healthCheckConfig")
            && let Some(health) = json::object(health, "healthCheckConfig", errors)
            && let Some(name) = json::get(health, "serviceName")
        {
            self.health_check_service_name =
                json::string(name, "healthCheckConfig.serviceName", errors).map(str::to_owned);
        }
        if let Some(list) = json::get(top, "methodConfig")
            && let Some(list) = json::array(list, "methodConfig", errors)
        {
            for (i, entry) in list.iter().enumerate() {
                self.read_method_config(entry, &format!("methodConfig[{i}]"), errors);
            }
        }
    }

    fn read_method_config(&mut self, entry: &Value, path: &str, errors: &mut Errors) {
        let Some(entry) = json::object(entry, path, errors) else {
            return;
        };
        let config = MethodConfig::read(entry, path, errors);
        let index = self.method_configs.len();
        let mut named = false;
        if let Some(names) = json::get(entry, "name") {
            let names_path = field(path, "name");
            for (j, name) in json::array(names, &names_path, errors)
                .unwrap_or_default()
                .iter()
                .enumerate()
            {
                let name_path = format!("{names_path}[{j}]");
                named |= self.add_name(name, index, &name_path, errors);
            }
        }
        // An entry that names no method applies to none (gRPC C++ and
        // grpc-go skip it).
        if named {
            self.method_configs.push(config);
        }
    }

    /// Maps the name to the entry at `index`. Returns whether it did.
    fn add_name(&mut self, name: &Value, index: usize, path: &str, errors: &mut Errors) -> bool {
        let Some(name) = json::object(name, path, errors) else {
            return false;
        };
        let mut part = |key| {
            let value = json::get(name, key)?;
            json::string(value, &field(path, key), errors).filter(|s| !s.is_empty())
        };
        let (service, method) = (part("service"), part("method"));
        match (service, method) {
            (None, Some(_)) => {
                errors.add(path, "method name populated without service name");
                false
            }
            (None, None) => {
                if self.default.is_some() {
                    errors.add(path, "duplicate default method config");
                    return false;
                }
                self.default = Some(index);
                true
            }
            (Some(service), method) => {
                let key = format!("/{service}/{}", method.unwrap_or(""));
                match self.by_path.entry(key) {
                    Entry::Occupied(e) => {
                        errors.add(
                            path,
                            format!("multiple method configs for path {}", e.key()),
                        );
                        false
                    }
                    Entry::Vacant(e) => {
                        e.insert(index);
                        true
                    }
                }
            }
        }
    }

    /// The settings for a call to `path` (`/package.Service/Method`): the
    /// entry naming that method, else the one naming its service, else the
    /// default entry (`"name": [{}]`), else `None`.
    pub fn method_config(&self, path: &str) -> Option<&MethodConfig> {
        let found = self.by_path.get(path).or_else(|| {
            let (service, _method) = path.strip_prefix('/')?.split_once('/')?;
            self.by_path.get(&format!("/{service}/"))
        });
        found
            .or(self.default.as_ref())
            .map(|&i| &self.method_configs[i])
    }

    /// The `loadBalancingConfig` list, as JSON. It is checked only to be a
    /// list.
    pub fn load_balancing_config(&self) -> Option<&Value> {
        self.load_balancing_config.as_ref()
    }

    /// The deprecated `loadBalancingPolicy` name, used when there is no
    /// `loadBalancingConfig`.
    pub fn load_balancing_policy(&self) -> Option<&str> {
        self.load_balancing_policy.as_deref()
    }

    /// The retry throttling policy, shared by all calls to a server.
    pub fn retry_throttling(&self) -> Option<&RetryThrottling> {
        self.retry_throttling.as_ref()
    }

    /// The service whose health a client checks on each connection
    /// (`healthCheckConfig.serviceName`, gRFC A17), with the
    /// `grpc.health.v1.Health/Watch` stream. `Some("")` checks the server's
    /// overall health; `None` checks nothing.
    pub fn health_check_service_name(&self) -> Option<&str> {
        self.health_check_service_name.as_deref()
    }
}

impl std::str::FromStr for ServiceConfig {
    type Err = ServiceConfigError;

    fn from_str(json: &str) -> Result<Self, Self::Err> {
        Self::parse(json)
    }
}

impl MethodConfig {
    fn read(entry: &Map<String, Value>, path: &str, errors: &mut Errors) -> Self {
        let mut config = MethodConfig::default();
        let read = |key: &str| json::get(entry, key).map(|value| (value, field(path, key)));
        if let Some((v, p)) = read("timeout") {
            config.timeout = json::duration(v, &p, errors);
        }
        if let Some((v, p)) = read("waitForReady") {
            config.wait_for_ready = json::boolean(v, &p, errors);
        }
        let size = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        if let Some((v, p)) = read("maxRequestMessageBytes") {
            config.max_request_message_bytes = json::unsigned(v, &p, errors).map(size);
        }
        if let Some((v, p)) = read("maxResponseMessageBytes") {
            config.max_response_message_bytes = json::unsigned(v, &p, errors).map(size);
        }
        let retry = read("retryPolicy");
        let hedging = read("hedgingPolicy");
        if let Some((v, p)) = &retry {
            config.retry_policy = policy::read_retry_policy(v, p, errors);
        }
        if let Some((v, p)) = &hedging {
            config.hedging_policy = policy::read_hedging_policy(v, p, errors);
        }
        if let (Some(_), Some((_, p))) = (retry, hedging) {
            errors.add(&p, "cannot be set together with retryPolicy");
        }
        config
    }

    /// How failed calls are retried. Never set together with
    /// [`hedging_policy`](Self::hedging_policy).
    pub fn retry_policy(&self) -> Option<&RetryPolicy> {
        self.retry_policy.as_ref()
    }

    /// How calls are hedged. Never set together with
    /// [`retry_policy`](Self::retry_policy).
    pub fn hedging_policy(&self) -> Option<&HedgingPolicy> {
        self.hedging_policy.as_ref()
    }

    /// The deadline for calls, from when they start (`timeout`). A shorter
    /// deadline set on the call wins.
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// Whether calls wait for the channel to be ready instead of failing
    /// fast (`waitForReady`).
    pub fn wait_for_ready(&self) -> Option<bool> {
        self.wait_for_ready
    }

    /// The largest request message, in bytes (`maxRequestMessageBytes`).
    pub fn max_request_message_bytes(&self) -> Option<usize> {
        self.max_request_message_bytes
    }

    /// The largest response message, in bytes (`maxResponseMessageBytes`).
    pub fn max_response_message_bytes(&self) -> Option<usize> {
        self.max_response_message_bytes
    }
}

#[cfg(test)]
mod tests;
