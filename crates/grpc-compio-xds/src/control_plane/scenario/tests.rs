use super::*;
use crate::resource::{DecodeContext, ResourceType};

const EXAMPLE: &str = r#"{
  "listeners": [{"name": "svc", "route_config": "rc",
                 "fault": {"abort": {"grpc_status": 14, "percent": 50}}}],
  "route_configs": [{"name": "rc", "virtual_hosts": [{"domains": ["*"], "routes": [
    {"prefix": "/", "headers": [{"name": "x-route", "exact": "a"}], "cluster": "a",
     "fault": {"delay": {"fixed_ms": 1500, "percent": 10}}},
    {"path": "/svc/M", "weighted_clusters": {"a": 1, "b": 3}},
    {"prefix": "/", "cluster": "agg"}
  ]}]}],
  "clusters": [{"name": "a", "lb_policy": "round_robin", "max_requests": 5, "lrs": true},
               {"name": "b", "lb_policy": "ring_hash", "eds_service_name": "b-svc"},
               {"name": "agg", "aggregate": ["a", "dns"]},
               {"name": "dns", "dns": "localhost:8080"}],
  "endpoints": [{"name": "a", "addresses": ["127.0.0.1:8081", ["[::1]:8082", "127.0.0.1:8085"]],
                 "drops": [{"category": "lb", "per_million": 100}]},
                {"name": "b-svc", "localities": [
                   {"zone": "z1", "weight": 2, "priority": 0, "addresses": ["127.0.0.1:8083"]},
                   {"zone": "z2", "weight": 1, "priority": 1, "addresses": ["127.0.0.1:8084"]}]}]
}"#;

#[test]
fn every_resource_validates() {
    let s = Scenario::from_json(EXAMPLE).unwrap();
    assert_eq!(s.resources.len(), 8);
    for (ty, name, any) in &s.resources {
        let (decoded, r) = ty.decode(any, &DecodeContext::default()).unwrap();
        assert_eq!(&decoded, name);
        r.unwrap_or_else(|e| panic!("{ty} {name}: {e}"));
    }
    let store = Store::from_scenario(&s);
    assert_eq!(store.names(ResourceType::Cluster), ["a", "agg", "b", "dns"]);
}

#[test]
fn bad_scenarios() {
    for (text, want) in [
        ("[", "invalid scenario"),
        (r#"{"listeners": [{"name": "l"}]}"#, "route_config"),
        (
            r#"{"route_configs": [{"name": "r", "virtual_hosts": [{"routes": [{}]}]}]}"#,
            "a route needs cluster",
        ),
        (
            r#"{"clusters": [{"name": "c", "lb_policy": "maglev"}]}"#,
            "unknown lb_policy",
        ),
        (
            r#"{"endpoints": [{"name": "e", "addresses": ["nope"]}]}"#,
            "host:port",
        ),
        (
            r#"{"endpoints": [{"name": "e", "addresses": [[]]}]}"#,
            "list of an endpoint's addresses",
        ),
    ] {
        let e = Scenario::from_json(text).unwrap_err().to_string();
        assert!(e.contains(want), "{text}: {e}");
    }
}
