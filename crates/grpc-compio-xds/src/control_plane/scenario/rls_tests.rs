use super::*;
use crate::resource::DecodeContext;
use crate::resource::route::{RLS_PLUGIN_TYPE, RouteConfiguration};

#[test]
fn rls_plugin_routes_validate() {
    let s = Scenario::from_json(
        r#"{"route_configs": [{"name": "rc",
             "rls": [{"name": "rls", "lookup_service": "127.0.0.1:1"}],
             "virtual_hosts": [{"routes": [{"prefix": "/", "cluster_specifier_plugin": "rls"}]}]}]}"#,
    )
    .unwrap();
    let (ty, _, any) = &s.resources[0];
    let (_, r) = ty.decode(any, &DecodeContext::default()).unwrap();
    let r = r.unwrap();
    let rc = r.downcast_ref::<RouteConfiguration>().unwrap();
    assert_eq!(
        rc.cluster_specifier_plugins["rls"].type_name,
        RLS_PLUGIN_TYPE
    );
    // A route naming no plugin, cluster or action is refused.
    assert!(
        Scenario::from_json(r#"{"route_configs": [{"name": "rc", "virtual_hosts": [{"routes": [{"prefix": "/"}]}]}]}"#)
            .is_err()
    );
}

/// Every malformed piece of a scenario is refused with its reason;
/// the less common valid forms are taken.
#[test]
fn malformed_scenarios_are_refused() {
    let route = |r: &str| {
        format!(
            r#"{{"route_configs": [{{"name": "rc", "virtual_hosts": [{{"routes": [{r}]}}]}}]}}"#
        )
    };
    let endpoint = |a: &str| format!(r#"{{"endpoints": [{{"name": "e", "addresses": [{a}]}}]}}"#);
    let listener = |f: &str| {
        format!(r#"{{"listeners": [{{"name": "l", "route_config": "rc", "fault": {f}}}]}}"#)
    };
    for (bad, why) in [
        (r#"{"listeners": 1}"#.to_owned(), "must be an array"),
        (listener(r#"{"abort": {}}"#), "grpc_status or http_status"),
        (listener(r#"{"delay": {}}"#), "fixed_ms"),
        (
            route(r#"{"prefix": "/", "cluster": "a", "headers": [{"name": "x"}]}"#),
            "exact, prefix or present",
        ),
        (endpoint(r#""127.0.0.1:port""#), "bad port"),
        (endpoint(r#"["127.0.0.1:1", "127.0.0.1:port"]"#), "bad port"),
        (endpoint("5"), "an address is a string"),
        (
            r#"{"endpoints": [{"name": "e", "drops": [{"per_million": 1}]}]}"#.to_owned(),
            "a drop",
        ),
        (
            r#"{"clusters": [{"name": "c", "aggregate": "a"}]}"#.to_owned(),
            "aggregate",
        ),
        (
            r#"{"server_listeners": [{"address": "0.0.0.0:1", "rbac": {"action": "MAYBE"}}]}"#
                .to_owned(),
            "rbac action",
        ),
        (
            r#"{"server_listeners": [{"address": "0.0.0.0:1", "routes": [{"prefix": "/"}]}]}"#
                .to_owned(),
            "",
        ),
    ] {
        let err = Scenario::from_json(&bad).unwrap_err().to_string();
        assert!(err.contains(why), "{bad}: {err}");
    }
    for good in [
        listener(r#"{"abort": {"http_status": 503}}"#),
        route(r#"{"prefix": "/", "cluster": "a", "headers": [{"name": "x", "prefix": "p"}]}"#),
        route(r#"{"prefix": "/", "cluster": "a", "headers": [{"name": "x", "present": true}]}"#),
        r#"{"clusters": [{"name": "c", "lb_policy": "least_request"}]}"#.to_owned(),
        r#"{"server_listeners": [{"address": "0.0.0.0:1", "rbac": {"action": "ALLOW"},
            "routes": [{"prefix": "/", "cluster": "a"}]}]}"#
            .to_owned(),
    ] {
        assert!(Scenario::from_json(&good).is_ok(), "{good}");
    }
}
