//! The RLS configuration: the `RouteLookupConfig` of gRFC A36, from its
//! proto (as xDS carries it) or from the JSON of the `rls_experimental`
//! load-balancing policy, validated and with its defaults applied.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use serde_json::{Map, Value};

use crate::keys::{HeaderKey, KeyBuilder, KeyBuilders};
use crate::pb;

/// The longest `max_age` (unless `stale_age` is set) and `stale_age`.
pub const MAX_MAX_AGE: Duration = Duration::from_secs(5 * 60);

/// The lookup timeout when the configuration has none.
pub const DEFAULT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// The largest cache, and the size used when the configuration has none.
pub const MAX_CACHE_SIZE_BYTES: usize = 5 << 20;

/// A validated `RouteLookupConfig`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RouteLookup {
    /// How lookup requests are keyed, by method.
    pub key_builders: KeyBuilders,
    /// The lookup service, as a target (`host:port` or a URI).
    pub lookup_service: String,
    /// How long a lookup may take.
    pub lookup_service_timeout: Duration,
    /// How long an answer is used.
    pub max_age: Duration,
    /// When an answer still in use is looked up again in the background.
    /// Equal to `max_age` when it is never refreshed early.
    pub stale_age: Duration,
    /// About how much memory the cache may take.
    pub cache_size_bytes: usize,
    /// Where calls go when a lookup fails, if anywhere.
    pub default_target: Option<String>,
}

/// The configuration of the RLS policy: the lookup, and the policy of the
/// child channels (kept as JSON; see [`RlsChannel`](crate::RlsChannel)).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RlsConfig {
    /// The lookup.
    pub route_lookup: RouteLookup,
    /// The child policy list, as given.
    pub child_policy: Vec<Value>,
    /// The field of the child policy's config that names the target.
    pub child_policy_config_target_field_name: String,
}

/// Why an RLS configuration is not valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum ConfigError {
    /// The configuration breaks a rule of gRFC A36.
    #[error("invalid RLS configuration: {0}")]
    Invalid(String),
}

fn invalid(what: impl Into<String>) -> ConfigError {
    ConfigError::Invalid(what.into())
}

impl RouteLookup {
    /// Validates `config` and applies the defaults: a 10 s lookup timeout,
    /// a `max_age` of at most 5 minutes (longer only with a `stale_age`),
    /// a `stale_age` of at most `max_age` and 5 minutes, and a cache of
    /// at most 5 MiB. HTTP key builders and `valid_targets` are ignored, as
    /// gRPC does.
    pub fn from_proto(config: &pb::RouteLookupConfig) -> Result<RouteLookup, ConfigError> {
        let key_builders = key_builders(&config.grpc_keybuilders)?;
        if config.lookup_service.is_empty() {
            return Err(invalid("lookup_service is empty"));
        }
        if config.lookup_service.parse::<http::Uri>().is_err() {
            return Err(invalid(format!(
                "lookup_service {:?} is not a target",
                config.lookup_service
            )));
        }
        let duration = |d: &Option<prost_types::Duration>, name: &str| {
            d.as_ref().map(|d| to_duration(d, name)).transpose()
        };
        let lookup_service_timeout =
            duration(&config.lookup_service_timeout, "lookup_service_timeout")?
                .filter(|d| !d.is_zero())
                .unwrap_or(DEFAULT_LOOKUP_TIMEOUT);
        let max_age = duration(&config.max_age, "max_age")?.filter(|d| !d.is_zero());
        let stale_age = duration(&config.stale_age, "stale_age")?.filter(|d| !d.is_zero());
        let (max_age, stale_age) = match (max_age, stale_age) {
            (None, Some(_)) => return Err(invalid("stale_age is set without max_age")),
            (max_age, None) => {
                let max_age = max_age.unwrap_or(MAX_MAX_AGE).min(MAX_MAX_AGE);
                (max_age, max_age)
            }
            (Some(max_age), Some(stale_age)) => (max_age, stale_age.min(MAX_MAX_AGE).min(max_age)),
        };
        let cache_size_bytes = match config.cache_size_bytes {
            n if n < 0 => return Err(invalid("cache_size_bytes is negative")),
            0 => MAX_CACHE_SIZE_BYTES,
            n => usize::try_from(n)
                .unwrap_or(usize::MAX)
                .min(MAX_CACHE_SIZE_BYTES),
        };
        Ok(RouteLookup {
            key_builders,
            lookup_service: config.lookup_service.clone(),
            lookup_service_timeout,
            max_age,
            stale_age,
            cache_size_bytes,
            default_target: Some(config.default_target.clone()).filter(|t| !t.is_empty()),
        })
    }

    /// Reads the proto JSON form of a `RouteLookupConfig` (camelCase
    /// fields, durations like `"10s"`) and validates it.
    pub fn from_json(json: &Value) -> Result<RouteLookup, ConfigError> {
        RouteLookup::from_proto(&route_lookup_config(json)?)
    }
}

impl RlsConfig {
    /// Reads the JSON config of the `rls_experimental` policy:
    /// `routeLookupConfig` (required), `childPolicy` (a non-empty list,
    /// required) and `childPolicyConfigTargetFieldName` (required).
    /// `routeLookupChannelServiceConfig` is ignored.
    pub fn from_json(json: &str) -> Result<RlsConfig, ConfigError> {
        let value: Value =
            serde_json::from_str(json).map_err(|e| invalid(format!("not JSON: {e}")))?;
        let object = object(&value, "the RLS config")?;
        let route_lookup = RouteLookup::from_json(
            object
                .get("routeLookupConfig")
                .ok_or_else(|| invalid("routeLookupConfig is missing"))?,
        )?;
        let child_policy = match object.get("childPolicy") {
            Some(Value::Array(list)) if !list.is_empty() => list.clone(),
            _ => return Err(invalid("childPolicy must be a non-empty list")),
        };
        let field = match object.get("childPolicyConfigTargetFieldName") {
            Some(Value::String(s)) if !s.is_empty() => s.clone(),
            _ => return Err(invalid("childPolicyConfigTargetFieldName is missing")),
        };
        Ok(RlsConfig {
            route_lookup,
            child_policy,
            child_policy_config_target_field_name: field,
        })
    }
}

fn to_duration(d: &prost_types::Duration, name: &str) -> Result<Duration, ConfigError> {
    if d.seconds < 0 || d.nanos < 0 || d.nanos >= 1_000_000_000 {
        return Err(invalid(format!("{name} is not a valid duration")));
    }
    Ok(Duration::new(d.seconds as u64, d.nanos as u32))
}

fn key_builders(builders: &[pb::GrpcKeyBuilder]) -> Result<KeyBuilders, ConfigError> {
    let mut by_name = HashMap::new();
    for builder in builders {
        if builder.names.is_empty() {
            return Err(invalid("a grpc_keybuilder has no names"));
        }
        let built = key_builder(builder)?;
        for name in &builder.names {
            if name.service.is_empty() {
                return Err(invalid("a grpc_keybuilder name has no service"));
            }
            let key = (name.service.clone(), name.method.clone());
            if by_name.insert(key, built.clone()).is_some() {
                return Err(invalid(format!(
                    "grpc_keybuilder name {}/{} appears twice",
                    name.service, name.method
                )));
            }
        }
    }
    Ok(KeyBuilders::new(by_name))
}

fn key_builder(builder: &pb::GrpcKeyBuilder) -> Result<KeyBuilder, ConfigError> {
    let mut keys = HashSet::new();
    let mut unique = |key: &str| {
        if keys.insert(key.to_owned()) {
            Ok(())
        } else {
            Err(invalid(format!(
                "key {key:?} appears twice in a grpc_keybuilder"
            )))
        }
    };
    let mut headers = Vec::new();
    for matcher in &builder.headers {
        if matcher.required_match {
            return Err(invalid(
                "required_match is not allowed in a grpc_keybuilder",
            ));
        }
        if matcher.key.is_empty() {
            return Err(invalid("a header matcher has no key"));
        }
        if matcher.names.is_empty() {
            return Err(invalid(format!(
                "header matcher {:?} has no names",
                matcher.key
            )));
        }
        unique(&matcher.key)?;
        headers.push(HeaderKey {
            key: matcher.key.clone(),
            names: matcher
                .names
                .iter()
                .map(|n| n.to_ascii_lowercase())
                .collect(),
        });
    }
    let extra = builder.extra_keys.clone().unwrap_or_default();
    for key in [&extra.host, &extra.service, &extra.method] {
        if !key.is_empty() {
            unique(key)?;
        }
    }
    let mut constant_keys = BTreeMap::new();
    for (key, value) in &builder.constant_keys {
        if key.is_empty() {
            return Err(invalid("a constant key is empty"));
        }
        unique(key)?;
        constant_keys.insert(key.clone(), value.clone());
    }
    let name = |s: &String| Some(s.clone()).filter(|s| !s.is_empty());
    Ok(KeyBuilder {
        headers,
        host_key: name(&extra.host),
        service_key: name(&extra.service),
        method_key: name(&extra.method),
        constant_keys,
    })
}

// The proto JSON form, read by hand.

fn object<'a>(value: &'a Value, what: &str) -> Result<&'a Map<String, Value>, ConfigError> {
    value
        .as_object()
        .ok_or_else(|| invalid(format!("{what} is not an object")))
}

fn string(object: &Map<String, Value>, field: &str) -> Result<String, ConfigError> {
    match object.get(field) {
        None => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(invalid(format!("{field} is not a string"))),
    }
}

fn list<'a>(object: &'a Map<String, Value>, field: &str) -> Result<&'a [Value], ConfigError> {
    match object.get(field) {
        None => Ok(&[]),
        Some(Value::Array(list)) => Ok(list),
        Some(_) => Err(invalid(format!("{field} is not a list"))),
    }
}

fn strings(object: &Map<String, Value>, field: &str) -> Result<Vec<String>, ConfigError> {
    list(object, field)?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid(format!("{field} has a non-string")))
        })
        .collect()
}

/// A proto JSON duration: seconds with up to 9 decimals and an `s`.
fn json_duration(
    object: &Map<String, Value>,
    field: &str,
) -> Result<Option<prost_types::Duration>, ConfigError> {
    let Some(value) = object.get(field) else {
        return Ok(None);
    };
    let bad = || invalid(format!("{field} is not a duration like \"1.5s\""));
    let text = value.as_str().ok_or_else(bad)?;
    let number = text.strip_suffix('s').ok_or_else(bad)?;
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || fraction.len() > 9
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(bad());
    }
    let seconds: i64 = whole.parse().map_err(|_| bad())?;
    let nanos: i32 = if fraction.is_empty() {
        0
    } else {
        format!("{fraction:0<9}").parse().map_err(|_| bad())?
    };
    Ok(Some(prost_types::Duration { seconds, nanos }))
}

fn route_lookup_config(json: &Value) -> Result<pb::RouteLookupConfig, ConfigError> {
    let object = object(json, "routeLookupConfig")?;
    let mut grpc_keybuilders = Vec::new();
    for builder in list(object, "grpcKeybuilders")? {
        let builder = object_of(builder, "a grpcKeybuilder")?;
        let mut names = Vec::new();
        for name in list(builder, "names")? {
            let name = object_of(name, "a grpcKeybuilder name")?;
            names.push(pb::grpc_key_builder::Name {
                service: string(name, "service")?,
                method: string(name, "method")?,
            });
        }
        let mut headers = Vec::new();
        for header in list(builder, "headers")? {
            let header = object_of(header, "a header matcher")?;
            headers.push(pb::NameMatcher {
                key: string(header, "key")?,
                names: strings(header, "names")?,
                required_match: match header.get("requiredMatch") {
                    None => false,
                    Some(Value::Bool(b)) => *b,
                    Some(_) => return Err(invalid("requiredMatch is not a boolean")),
                },
            });
        }
        let extra_keys = match builder.get("extraKeys") {
            None => None,
            Some(extra) => {
                let extra = object_of(extra, "extraKeys")?;
                Some(pb::grpc_key_builder::ExtraKeys {
                    host: string(extra, "host")?,
                    service: string(extra, "service")?,
                    method: string(extra, "method")?,
                })
            }
        };
        let mut constant_keys = HashMap::new();
        if let Some(constants) = builder.get("constantKeys") {
            for (key, value) in object_of(constants, "constantKeys")? {
                let value = value
                    .as_str()
                    .ok_or_else(|| invalid("a constant key's value is not a string"))?;
                constant_keys.insert(key.clone(), value.to_owned());
            }
        }
        grpc_keybuilders.push(pb::GrpcKeyBuilder {
            names,
            extra_keys,
            headers,
            constant_keys,
        });
    }
    let cache_size_bytes = match object.get("cacheSizeBytes") {
        None => 0,
        Some(Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| invalid("cacheSizeBytes is not an integer"))?,
        Some(Value::String(s)) => s
            .parse()
            .map_err(|_| invalid("cacheSizeBytes is not an integer"))?,
        Some(_) => return Err(invalid("cacheSizeBytes is not an integer")),
    };
    Ok(pb::RouteLookupConfig {
        http_keybuilders: Vec::new(),
        grpc_keybuilders,
        lookup_service: string(object, "lookupService")?,
        lookup_service_timeout: json_duration(object, "lookupServiceTimeout")?,
        max_age: json_duration(object, "maxAge")?,
        stale_age: json_duration(object, "staleAge")?,
        cache_size_bytes,
        valid_targets: strings(object, "validTargets")?,
        default_target: string(object, "defaultTarget")?,
    })
}

fn object_of<'a>(value: &'a Value, what: &str) -> Result<&'a Map<String, Value>, ConfigError> {
    object(value, what)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn lookup(json: Value) -> Result<RouteLookup, ConfigError> {
        RouteLookup::from_json(&json)
    }

    fn base() -> Value {
        json!({
            "grpcKeybuilders": [{
                "names": [{"service": "pkg.Svc", "method": "Get"}, {"service": "pkg.Other"}],
                "headers": [{"key": "user", "names": ["X-User", "x-uid"]}],
                "extraKeys": {"host": "h", "service": "s", "method": "m"},
                "constantKeys": {"k": "v"}
            }],
            "lookupService": "rls.example.com:443",
        })
    }

    fn with(mut value: Value, field: &str, v: Value) -> Value {
        value[field] = v;
        value
    }

    #[test]
    fn defaults() {
        let config = lookup(base()).unwrap();
        assert_eq!(config.lookup_service, "rls.example.com:443");
        assert_eq!(config.lookup_service_timeout, DEFAULT_LOOKUP_TIMEOUT);
        assert_eq!(
            (config.max_age, config.stale_age),
            (MAX_MAX_AGE, MAX_MAX_AGE)
        );
        assert_eq!(config.cache_size_bytes, MAX_CACHE_SIZE_BYTES);
        assert_eq!(config.default_target, None);
        assert_eq!(config.key_builders.len(), 2);
    }

    #[test]
    fn ages() {
        let ages = |max: Option<&str>, stale: Option<&str>| {
            let mut v = base();
            if let Some(max) = max {
                v["maxAge"] = json!(max);
            }
            if let Some(stale) = stale {
                v["staleAge"] = json!(stale);
            }
            lookup(v).map(|c| (c.max_age.as_secs(), c.stale_age.as_secs()))
        };
        assert_eq!(ages(Some("30s"), None), Ok((30, 30)));
        assert_eq!(ages(Some("600s"), None), Ok((300, 300)), "clamped");
        assert_eq!(ages(Some("30s"), Some("10s")), Ok((30, 10)));
        assert_eq!(ages(Some("30s"), Some("60s")), Ok((30, 30)), "stale <= max");
        assert_eq!(
            ages(Some("900s"), Some("600s")),
            Ok((900, 300)),
            "max_age is not clamped when stale_age is set; stale_age is"
        );
        assert!(ages(None, Some("10s")).is_err());
        assert_eq!(
            ages(Some("0s"), None),
            Ok((300, 300)),
            "zero means the longest"
        );
        let config = lookup(with(base(), "lookupServiceTimeout", json!("2.5s"))).unwrap();
        assert_eq!(config.lookup_service_timeout, Duration::from_millis(2500));
    }

    #[test]
    fn cache_size() {
        let size = |v: Value| lookup(with(base(), "cacheSizeBytes", v)).map(|c| c.cache_size_bytes);
        assert_eq!(size(json!(1000)), Ok(1000));
        assert_eq!(size(json!("2000")), Ok(2000), "int64 as a JSON string");
        assert_eq!(size(json!(1i64 << 40)), Ok(MAX_CACHE_SIZE_BYTES));
        assert!(size(json!(-1)).is_err());
        assert!(size(json!(1.5)).is_err());
    }

    #[test]
    fn invalid_configs() {
        let mut bad = vec![
            with(base(), "lookupService", json!("")),
            with(base(), "lookupService", json!("not a uri")),
            with(base(), "maxAge", json!("10")),
            with(base(), "maxAge", json!("-1s")),
            with(base(), "maxAge", json!("1.0000000001s")),
            with(base(), "grpcKeybuilders", json!([{"names": []}])),
            with(
                base(),
                "grpcKeybuilders",
                json!([{"names": [{"method": "Get"}]}]),
            ),
            with(
                base(),
                "grpcKeybuilders",
                json!([{"names": [{"service": "a"}]}, {"names": [{"service": "a"}]}]),
            ),
        ];
        for headers in [
            json!([{"key": "k", "names": ["a"], "requiredMatch": true}]),
            json!([{"key": "", "names": ["a"]}]),
            json!([{"key": "k", "names": []}]),
            json!([{"key": "k", "names": ["a"]}, {"key": "k", "names": ["b"]}]),
        ] {
            bad.push(with(
                base(),
                "grpcKeybuilders",
                json!([{"names": [{"service": "a"}], "headers": headers}]),
            ));
        }
        bad.push(with(
            base(),
            "grpcKeybuilders",
            json!([{"names": [{"service": "a"}], "extraKeys": {"host": "k", "method": "k"}}]),
        ));
        bad.push(with(
            base(),
            "grpcKeybuilders",
            json!([{"names": [{"service": "a"}], "headers": [{"key": "k", "names": ["a"]}],
                    "constantKeys": {"k": "v"}}]),
        ));
        for v in bad {
            assert!(lookup(v.clone()).is_err(), "{v}");
        }
    }

    #[test]
    fn rls_policy_json() {
        let config = RlsConfig::from_json(
            &json!({
                "routeLookupConfig": with(base(), "defaultTarget", json!("fallback:443")),
                "childPolicy": [{"pick_first": {}}],
                "childPolicyConfigTargetFieldName": "serviceName",
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(
            config.route_lookup.default_target.as_deref(),
            Some("fallback:443")
        );
        assert_eq!(config.child_policy_config_target_field_name, "serviceName");
        for bad in [
            json!({"childPolicy": [{}], "childPolicyConfigTargetFieldName": "x"}),
            json!({"routeLookupConfig": base(), "childPolicyConfigTargetFieldName": "x"}),
            json!({"routeLookupConfig": base(), "childPolicy": [], "childPolicyConfigTargetFieldName": "x"}),
            json!({"routeLookupConfig": base(), "childPolicy": [{}]}),
        ] {
            assert!(RlsConfig::from_json(&bad.to_string()).is_err(), "{bad}");
        }
    }
}
