//! The policy registry: policy names to builders, and the parsing of
//! `loadBalancingConfig` lists from the service config.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;

use serde_json::{Map, Value};

use super::BuildContext;
use super::LoadBalancer;
pub use crate::client::service_config::json::Errors as ConfigErrors;
use crate::client::service_config::json::{self, Errors};
use crate::client::service_config::{ServiceConfig, ServiceConfigError};

/// A policy's parsed and validated config. It builds the policy.
///
/// Parents keep their children's configs as `Rc<dyn LbConfig>`; a policy
/// reads its own back with [`config_of`](super::config_of).
pub trait LbConfig: fmt::Debug + 'static {
    /// The name of the policy, as in `loadBalancingConfig`.
    fn name(&self) -> &'static str;

    /// A new instance of the policy, with the seed of its random choices
    /// and the channel's waker in `ctx`.
    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer>;

    /// For the policy to read its own config type.
    fn as_any(&self) -> &dyn Any;
}

/// A policy's name and the parser of its config: what a [`Registry`] holds.
pub trait PolicyBuilder {
    /// The name of the policy, as in `loadBalancingConfig`.
    fn name(&self) -> &'static str;

    /// Parses the policy's config object (the value of its entry in a
    /// `loadBalancingConfig` list), adding an error per invalid field under
    /// `path`. Child policy lists are parsed with `registry`.
    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        registry: &Registry,
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>>;
}

/// The policies a channel knows, by name.
///
/// [`Registry::default`] has every policy grpc-compio implements. Other
/// crates [`register`](Registry::register) theirs, and give the registry to
/// a channel with [`Balanced::registry`](crate::client::Balanced::registry).
#[derive(Clone)]
pub struct Registry {
    builders: HashMap<&'static str, Rc<dyn PolicyBuilder>>,
}

impl Default for Registry {
    /// `pick_first`, `round_robin`, `ring_hash_experimental`,
    /// `least_request_experimental`, `weighted_round_robin`,
    /// `outlier_detection_experimental`, `priority_experimental`,
    /// `weighted_target_experimental`, `wrr_locality_experimental` and
    /// `random_subsetting_experimental`.
    fn default() -> Self {
        let mut registry = Registry {
            builders: HashMap::new(),
        };
        registry.register(super::pick_first::Builder);
        registry.register(super::round_robin::Builder);
        registry.register(super::ring_hash::Builder);
        registry.register(super::least_request::Builder);
        registry.register(super::weighted_round_robin::Builder);
        registry.register(super::outlier_detection::Builder);
        registry.register(super::priority::Builder);
        registry.register(super::weighted_target::Builder);
        registry.register(super::random_subsetting::Builder);
        registry.register(super::wrr_locality::Builder);
        registry
    }
}

impl fmt::Debug for Registry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<_> = self.builders.keys().collect();
        names.sort();
        f.debug_struct("Registry")
            .field("policies", &names)
            .finish()
    }
}

impl Registry {
    /// Adds a policy, replacing one of the same name.
    pub fn register(&mut self, builder: impl PolicyBuilder + 'static) {
        self.builders.insert(builder.name(), Rc::new(builder));
    }

    /// The builder of policy `name`, if registered.
    pub fn get(&self, name: &str) -> Option<&dyn PolicyBuilder> {
        self.builders.get(name).map(|b| &**b)
    }

    /// Parses a `loadBalancingConfig` list: the config of its first entry
    /// whose policy is registered. Entries of unknown policies are skipped,
    /// but an invalid config of the chosen one is an error, as gRPC does.
    pub fn parse_list(
        &self,
        list: &Value,
        path: &str,
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        let entries = json::array(list, path, errors)?;
        for (i, entry) in entries.iter().enumerate() {
            let entry_path = format!("{path}[{i}]");
            let object = json::object(entry, &entry_path, errors)?;
            let mut fields = object.iter();
            let (Some((name, config)), None) = (fields.next(), fields.next()) else {
                errors.add(&entry_path, "must have exactly one field, the policy name");
                return None;
            };
            let Some(builder) = self.get(name) else {
                continue;
            };
            let config_path = json::field(&entry_path, name);
            let config = json::object(config, &config_path, errors)?;
            return builder.parse_config(config, &config_path, self, errors);
        }
        errors.add(path, "no supported load balancing policy");
        None
    }

    /// Parses a `loadBalancingConfig` list, as JSON.
    pub fn parse_json(&self, list: &str) -> Result<Rc<dyn LbConfig>, ServiceConfigError> {
        let value: Value = serde_json::from_str(list).map_err(ServiceConfigError::json)?;
        self.parse(&value)
    }

    /// Parses a `loadBalancingConfig` list on its own.
    pub fn parse(&self, list: &Value) -> Result<Rc<dyn LbConfig>, ServiceConfigError> {
        let mut errors = Errors::default();
        let config = self.parse_list(list, "loadBalancingConfig", &mut errors);
        let config = errors.into_result(config)?;
        Ok(config.expect("a list with no errors has a config"))
    }

    /// The policy a service config selects: its `loadBalancingConfig`, or
    /// else the policy its deprecated `loadBalancingPolicy` names (in any
    /// case, with its default config). `None` when it selects none: the
    /// channel then uses its default policy.
    pub fn select(
        &self,
        config: &ServiceConfig,
    ) -> Result<Option<Rc<dyn LbConfig>>, ServiceConfigError> {
        if let Some(list) = config.load_balancing_config() {
            return self.parse(list).map(Some);
        }
        let Some(name) = config.load_balancing_policy() else {
            return Ok(None);
        };
        let name = name.to_ascii_lowercase();
        let mut errors = Errors::default();
        let parsed = match self.get(&name) {
            Some(builder) => {
                builder.parse_config(&Map::new(), "loadBalancingPolicy", self, &mut errors)
            }
            None => {
                errors.add("loadBalancingPolicy", format!("unknown policy {name:?}"));
                None
            }
        };
        errors.into_result(parsed)
    }
}

/// Reads the optional field `key` of a config object with `read`.
pub(crate) fn optional<T>(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
    errors: &mut Errors,
    read: impl FnOnce(&Value, &str, &mut Errors) -> Option<T>,
) -> Option<T> {
    let value = json::get(object, key)?;
    read(value, &json::field(path, key), errors)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> Result<Rc<dyn LbConfig>, ServiceConfigError> {
        Registry::default().parse(&serde_json::from_str(json).unwrap())
    }

    fn errors(json: &str) -> Vec<(String, String)> {
        parse(json)
            .unwrap_err()
            .field_errors()
            .map(|(f, e)| (f.to_owned(), e.to_owned()))
            .collect()
    }

    #[test]
    fn first_known_policy_wins() {
        let config =
            parse(r#"[{"unknown_policy": {}}, {"round_robin": {}}, {"pick_first": {}}]"#).unwrap();
        assert_eq!(config.name(), "round_robin");
    }

    #[test]
    fn no_known_policy_is_an_error() {
        assert_eq!(
            errors(r#"[{"unknown_policy": {}}]"#),
            [(
                "loadBalancingConfig".to_owned(),
                "no supported load balancing policy".to_owned()
            )]
        );
        assert_eq!(errors("[]")[0].1, "no supported load balancing policy");
    }

    #[test]
    fn malformed_entries_are_errors() {
        assert_eq!(errors("{}")[0].1, "is not an array");
        assert_eq!(
            errors(r#"[{"round_robin": {}, "pick_first": {}}]"#)[0],
            (
                "loadBalancingConfig[0]".to_owned(),
                "must have exactly one field, the policy name".to_owned()
            )
        );
        assert_eq!(
            errors(r#"[{"round_robin": 1}]"#)[0].0,
            "loadBalancingConfig[0].round_robin"
        );
    }

    #[test]
    fn invalid_config_of_the_chosen_policy_is_not_skipped() {
        let e =
            errors(r#"[{"least_request_experimental": {"choiceCount": 1}}, {"round_robin": {}}]"#);
        assert_eq!(
            e[0].0,
            "loadBalancingConfig[0].least_request_experimental.choiceCount"
        );
    }

    #[test]
    fn service_config_selects_a_policy() {
        let registry = Registry::default();
        let sc = r#"{"loadBalancingConfig": [{"ring_hash_experimental": {}}]}"#
            .parse::<ServiceConfig>()
            .unwrap();
        assert_eq!(
            registry.select(&sc).unwrap().unwrap().name(),
            "ring_hash_experimental"
        );
        let sc = r#"{"loadBalancingPolicy": "ROUND_ROBIN"}"#.parse::<ServiceConfig>().unwrap();
        assert_eq!(registry.select(&sc).unwrap().unwrap().name(), "round_robin");
        let sc = r#"{"loadBalancingPolicy": "nope"}"#.parse::<ServiceConfig>().unwrap();
        assert!(registry.select(&sc).is_err());
        // priority needs a config, so it can't be named alone.
        let sc = r#"{"loadBalancingPolicy": "priority_experimental"}"#
            .parse::<ServiceConfig>()
            .unwrap();
        assert!(registry.select(&sc).is_err());
        let sc = "{}".parse::<ServiceConfig>().unwrap();
        assert!(registry.select(&sc).unwrap().is_none());
    }

    #[test]
    fn registers_every_builtin() {
        let registry = Registry::default();
        for name in [
            "pick_first",
            "round_robin",
            "ring_hash_experimental",
            "least_request_experimental",
            "weighted_round_robin",
            "outlier_detection_experimental",
            "priority_experimental",
            "weighted_target_experimental",
            "random_subsetting_experimental",
            "wrr_locality_experimental",
        ] {
            assert!(registry.get(name).is_some(), "{name}");
        }
    }
}
