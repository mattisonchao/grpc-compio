//! Building the key of a lookup from a call: its method, the channel's
//! host and the call's headers, by the configured gRPC key builders.

use std::collections::{BTreeMap, HashMap};

use grpc_compio::metadata::MetadataMap;

/// The keys of a lookup (the `key_map` of a `RouteLookupRequest`), which
/// is also the key of the cache.
pub type KeyMap = BTreeMap<String, String>;

/// One header key: the first of `names` the call has supplies its value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeaderKey {
    pub(crate) key: String,
    /// Lower case.
    pub(crate) names: Vec<String>,
}

/// One `GrpcKeyBuilder`, validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyBuilder {
    pub(crate) headers: Vec<HeaderKey>,
    pub(crate) host_key: Option<String>,
    pub(crate) service_key: Option<String>,
    pub(crate) method_key: Option<String>,
    pub(crate) constant_keys: BTreeMap<String, String>,
}

/// The key builders of a configuration, by the `(service, method)` names
/// they apply to; an empty method applies to every method of the service.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeyBuilders {
    by_name: HashMap<(String, String), KeyBuilder>,
}

impl KeyBuilders {
    pub(crate) fn new(by_name: HashMap<(String, String), KeyBuilder>) -> Self {
        KeyBuilders { by_name }
    }

    /// How many names have a builder.
    pub fn len(&self) -> usize {
        self.by_name.len()
    }

    /// Whether no name has a builder: every lookup then has empty keys.
    pub fn is_empty(&self) -> bool {
        self.by_name.is_empty()
    }

    /// The keys of a call to `path` (`/pkg.Service/Method`) on a channel
    /// to `host`, with `metadata`.
    ///
    /// The builder for the service and method is used, or else the one for
    /// the whole service; with neither, the keys are empty. A header key
    /// takes the values of the first of its names the call has, joined
    /// with `,`; binary (`-bin`) headers are never used. The extra keys
    /// take the host, the service and the method, and constant keys are
    /// added as they are.
    pub fn build(&self, path: &str, host: &str, metadata: &MetadataMap) -> KeyMap {
        let mut keys = KeyMap::new();
        let Some((service, method)) = path.strip_prefix('/').and_then(|p| p.rsplit_once('/'))
        else {
            return keys;
        };
        let builder = self
            .by_name
            .get(&(service.to_owned(), method.to_owned()))
            .or_else(|| self.by_name.get(&(service.to_owned(), String::new())));
        let Some(builder) = builder else {
            return keys;
        };
        for header in &builder.headers {
            let value = header
                .names
                .iter()
                .find_map(|name| header_value(metadata, name));
            if let Some(value) = value {
                keys.insert(header.key.clone(), value);
            }
        }
        for (key, value) in [
            (&builder.host_key, host),
            (&builder.service_key, service),
            (&builder.method_key, method),
        ] {
            if let Some(key) = key {
                keys.insert(key.clone(), value.to_owned());
            }
        }
        for (key, value) in &builder.constant_keys {
            keys.insert(key.clone(), value.clone());
        }
        keys
    }
}

/// Every value of the text header `name`, joined with `,`; `None` when
/// the call has none.
fn header_value(metadata: &MetadataMap, name: &str) -> Option<String> {
    if name.ends_with("-bin") {
        return None;
    }
    let values: Vec<&str> = metadata
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    (!values.is_empty()).then(|| values.join(","))
}

#[cfg(test)]
mod tests {
    use grpc_compio::metadata::MetadataValue;
    use serde_json::json;

    use super::*;
    use crate::RouteLookup;

    fn builders(json: serde_json::Value) -> KeyBuilders {
        RouteLookup::from_json(&json!({"grpcKeybuilders": json, "lookupService": "rls:1"}))
            .unwrap()
            .key_builders
    }

    fn keys(pairs: &[(&str, &str)]) -> KeyMap {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn metadata(pairs: &[(&'static str, &'static str)]) -> MetadataMap {
        let mut m = MetadataMap::new();
        for (k, v) in pairs {
            m.append(*k, MetadataValue::from_static(v));
        }
        m
    }

    #[test]
    fn method_builder_beats_service_builder() {
        let b = builders(json!([
            {"names": [{"service": "pkg.Svc", "method": "Get"}], "constantKeys": {"b": "get"}},
            {"names": [{"service": "pkg.Svc"}], "constantKeys": {"b": "svc"}},
        ]));
        let none = MetadataMap::new();
        assert_eq!(b.build("/pkg.Svc/Get", "h", &none), keys(&[("b", "get")]));
        assert_eq!(b.build("/pkg.Svc/Put", "h", &none), keys(&[("b", "svc")]));
        assert_eq!(b.build("/pkg.Other/Get", "h", &none), KeyMap::new());
        assert_eq!(b.build("bad", "h", &none), KeyMap::new());
    }

    #[test]
    fn headers_extra_and_constant_keys() {
        let b = builders(json!([{
            "names": [{"service": "pkg.Svc"}],
            "headers": [
                {"key": "user", "names": ["X-User", "x-uid"]},
                {"key": "missing", "names": ["x-nope"]},
                {"key": "bin", "names": ["x-data-bin"]},
            ],
            "extraKeys": {"host": "host", "service": "service", "method": "method"},
            "constantKeys": {"c": "1"}
        }]));
        let m = metadata(&[("x-uid", "7"), ("x-user", "a"), ("x-user", "b")]);
        assert_eq!(
            b.build("/pkg.Svc/Get", "example.com", &m),
            keys(&[
                ("user", "a,b"),
                ("host", "example.com"),
                ("service", "pkg.Svc"),
                ("method", "Get"),
                ("c", "1"),
            ])
        );
        // The second name, when the first is absent.
        let m = metadata(&[("x-uid", "7")]);
        assert_eq!(b.build("/pkg.Svc/Get", "h", &m)["user"], "7");
    }
}
