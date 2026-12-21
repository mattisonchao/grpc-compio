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

#[test]
fn ill_typed_fields_are_refused() {
    let builder = |b: Value| with(base(), "grpcKeybuilders", json!([b]));
    let name = json!([{"service": "a"}]);
    let mut bad = vec![
        json!("not an object"),
        with(base(), "grpcKeybuilders", json!({})),
        builder(json!(1)),
        builder(json!({"names": [1]})),
        builder(json!({"names": [{"service": 1}]})),
        builder(json!({"names": [{"service": "a", "method": 1}]})),
        with(base(), "lookupService", json!(1)),
        with(base(), "lookupServiceTimeout", json!(5)),
        with(base(), "maxAge", json!("x.5s")),
        with(base(), "staleAge", json!("1.5")),
        with(base(), "validTargets", json!("a")),
        with(base(), "validTargets", json!(["a", 1])),
        with(base(), "defaultTarget", json!(1)),
        with(base(), "cacheSizeBytes", json!(1.5)),
        with(base(), "cacheSizeBytes", json!("x")),
        with(base(), "cacheSizeBytes", json!(true)),
    ];
    for b in [
        json!({"names": name, "headers": [1]}),
        json!({"names": name, "headers": [{"key": 1, "names": ["a"]}]}),
        json!({"names": name, "headers": [{"key": "k", "names": "a"}]}),
        json!({"names": name, "headers": [{"key": "k", "names": ["a"], "requiredMatch": "yes"}]}),
        json!({"names": name, "extraKeys": 1}),
        json!({"names": name, "extraKeys": {"host": 1}}),
        json!({"names": name, "extraKeys": {"service": 1}}),
        json!({"names": name, "extraKeys": {"method": 1}}),
        json!({"names": name, "constantKeys": 1}),
        json!({"names": name, "constantKeys": {"k": 1}}),
    ] {
        bad.push(builder(b));
    }
    for v in bad {
        assert!(lookup(v.clone()).is_err(), "{v}");
    }
}
