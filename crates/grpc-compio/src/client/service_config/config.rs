use std::collections::HashMap;
use std::collections::hash_map::Entry;

use serde_json::{Map, Value};

use super::json::ServiceConfigError;
use super::json::{Errors, field};
use super::policy::RetryThrottling;
use super::{MethodConfig, json, policy};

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

impl ServiceConfig {
    /// Validates a service config already parsed as JSON.
    pub fn from_json(value: &Value) -> Result<Self, ServiceConfigError> {
        #[cfg(test)]
        crate::util::record_fuzz_seed("service_config", value.to_string().as_bytes());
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

/// Parses and validates a service config in JSON (`json.parse::<ServiceConfig>()`).
///
/// Unknown fields are ignored. Every invalid field is reported in the
/// error, not only the first.
impl std::str::FromStr for ServiceConfig {
    type Err = ServiceConfigError;

    fn from_str(json: &str) -> Result<Self, Self::Err> {
        let value: Value = serde_json::from_str(json).map_err(ServiceConfigError::json)?;
        Self::from_json(&value)
    }
}
