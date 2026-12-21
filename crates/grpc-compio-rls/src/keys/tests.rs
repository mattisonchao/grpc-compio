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
