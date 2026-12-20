//! The RLS cluster specifier plugin's config, as the `routeLookupConfig`
//! JSON of the `rls_experimental` policy (gRFC A36's service config form).

use prost::Message;
use serde_json::{Map, Value, json};

use crate::pb::grpc::lookup::v1 as rls_pb;

fn duration(d: &Option<prost_types::Duration>) -> Option<Value> {
    d.as_ref().map(|d| {
        if d.nanos == 0 {
            json!(format!("{}s", d.seconds))
        } else {
            json!(format!("{}.{:09}s", d.seconds, d.nanos))
        }
    })
}

/// The `routeLookupConfig` of a `RouteLookupClusterSpecifier`'s bytes.
pub(crate) fn route_lookup_config_json(bytes: &[u8]) -> Result<Value, String> {
    let spec = rls_pb::RouteLookupClusterSpecifier::decode(bytes)
        .map_err(|e| format!("cannot decode RouteLookupClusterSpecifier: {e}"))?;
    let c = spec
        .route_lookup_config
        .ok_or("RouteLookupClusterSpecifier has no route_lookup_config")?;
    let mut out = Map::new();
    let builders: Vec<Value> = c
        .grpc_keybuilders
        .iter()
        .map(|b| {
            let mut kb = Map::new();
            kb.insert(
                "names".into(),
                b.names
                    .iter()
                    .map(|n| json!({"service": n.service, "method": n.method}))
                    .collect(),
            );
            kb.insert(
                "headers".into(),
                b.headers
                    .iter()
                    .map(|h| json!({"key": h.key, "names": h.names, "requiredMatch": h.required_match}))
                    .collect(),
            );
            if let Some(e) = &b.extra_keys {
                kb.insert(
                    "extraKeys".into(),
                    json!({"host": e.host, "service": e.service, "method": e.method}),
                );
            }
            if !b.constant_keys.is_empty() {
                let keys: Map<String, Value> = b
                    .constant_keys
                    .iter()
                    .map(|(k, v)| (k.clone(), json!(v)))
                    .collect();
                kb.insert("constantKeys".into(), Value::Object(keys));
            }
            Value::Object(kb)
        })
        .collect();
    out.insert("grpcKeybuilders".into(), Value::Array(builders));
    out.insert("lookupService".into(), json!(c.lookup_service));
    for (key, d) in [
        ("lookupServiceTimeout", &c.lookup_service_timeout),
        ("maxAge", &c.max_age),
        ("staleAge", &c.stale_age),
    ] {
        if let Some(v) = duration(d) {
            out.insert(key.into(), v);
        }
    }
    // proto3 JSON writes int64 as a string.
    out.insert(
        "cacheSizeBytes".into(),
        json!(c.cache_size_bytes.to_string()),
    );
    if !c.valid_targets.is_empty() {
        out.insert("validTargets".into(), json!(c.valid_targets));
    }
    if !c.default_target.is_empty() {
        out.insert("defaultTarget".into(), json!(c.default_target));
    }
    Ok(Value::Object(out))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn spec_bytes(lookup_service: &str) -> Vec<u8> {
        rls_pb::RouteLookupClusterSpecifier {
            route_lookup_config: Some(rls_pb::RouteLookupConfig {
                grpc_keybuilders: vec![rls_pb::GrpcKeyBuilder {
                    names: vec![rls_pb::grpc_key_builder::Name {
                        service: "pkg.Svc".into(),
                        method: String::new(),
                    }],
                    headers: vec![rls_pb::NameMatcher {
                        key: "user".into(),
                        names: vec!["x-user".into()],
                        required_match: false,
                    }],
                    extra_keys: Some(rls_pb::grpc_key_builder::ExtraKeys {
                        host: "host".into(),
                        service: String::new(),
                        method: String::new(),
                    }),
                    constant_keys: [("k".to_owned(), "v".to_owned())].into(),
                }],
                lookup_service: lookup_service.into(),
                lookup_service_timeout: Some(prost_types::Duration {
                    seconds: 2,
                    nanos: 0,
                }),
                max_age: Some(prost_types::Duration {
                    seconds: 300,
                    nanos: 0,
                }),
                cache_size_bytes: 1000,
                default_target: "fallback".into(),
                ..Default::default()
            }),
        }
        .encode_to_vec()
    }

    #[test]
    fn config_json() {
        let v = route_lookup_config_json(&spec_bytes("rls.example.com:443")).unwrap();
        assert_eq!(
            v,
            json!({
                "grpcKeybuilders": [{
                    "names": [{"service": "pkg.Svc", "method": ""}],
                    "headers": [{"key": "user", "names": ["x-user"], "requiredMatch": false}],
                    "extraKeys": {"host": "host", "service": "", "method": ""},
                    "constantKeys": {"k": "v"},
                }],
                "lookupService": "rls.example.com:443",
                "lookupServiceTimeout": "2s",
                "maxAge": "300s",
                "cacheSizeBytes": "1000",
                "defaultTarget": "fallback",
            })
        );
        assert!(route_lookup_config_json(&[0xff]).is_err());
        let empty = rls_pb::RouteLookupClusterSpecifier::default().encode_to_vec();
        assert!(
            route_lookup_config_json(&empty)
                .unwrap_err()
                .contains("no route_lookup_config")
        );
    }

    /// Optional parts left out stay out; sub-second durations keep their
    /// nanos; valid targets are listed.
    #[test]
    fn config_json_without_optional_parts() {
        let bytes = rls_pb::RouteLookupClusterSpecifier {
            route_lookup_config: Some(rls_pb::RouteLookupConfig {
                grpc_keybuilders: vec![rls_pb::GrpcKeyBuilder::default()],
                lookup_service: "rls:1".into(),
                stale_age: Some(prost_types::Duration {
                    seconds: 1,
                    nanos: 500_000_000,
                }),
                valid_targets: vec!["a".into(), "b".into()],
                ..Default::default()
            }),
        }
        .encode_to_vec();
        assert_eq!(
            route_lookup_config_json(&bytes).unwrap(),
            json!({
                "grpcKeybuilders": [{"names": [], "headers": []}],
                "lookupService": "rls:1",
                "staleAge": "1.500000000s",
                "cacheSizeBytes": "0",
                "validTargets": ["a", "b"],
            })
        );
    }
}
