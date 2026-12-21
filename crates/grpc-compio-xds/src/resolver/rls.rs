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
pub(crate) mod tests;
