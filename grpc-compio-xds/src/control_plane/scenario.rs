//! Scenarios: what a control plane serves, in a short JSON form.
//!
//! ```json
//! {
//!   "listeners": [{"name": "svc", "route_config": "rc",
//!                  "fault": {"abort": {"grpc_status": 14, "percent": 100}}}],
//!   "route_configs": [{"name": "rc", "virtual_hosts": [{"domains": ["*"], "routes": [
//!     {"prefix": "/", "headers": [{"name": "x-route", "exact": "a"}], "cluster": "a"},
//!     {"prefix": "/", "weighted_clusters": {"a": 1, "b": 3}}
//!   ]}]}],
//!   "clusters": [{"name": "a", "lb_policy": "round_robin"},
//!                {"name": "agg", "aggregate": ["a", "b"]},
//!                {"name": "dns", "dns": "localhost:8080"}],
//!   "endpoints": [{"name": "a", "addresses": ["127.0.0.1:8081"]},
//!                 {"name": "b", "localities": [
//!                    {"zone": "z1", "weight": 2, "priority": 0, "addresses": ["127.0.0.1:8082"]}]}]
//! }
//! ```
//!
//! - A listener is a client API listener with its routes in RDS
//!   (`route_config`). `fault` adds an HTTPFault filter before the router:
//!   `abort` (`grpc_status` or `http_status`) and `delay` (`fixed_ms`),
//!   each with a `percent`.
//! - A route matches `prefix` (default `/`) or `path`, and `headers`
//!   (`exact`, `prefix` or `present`), and goes to a `cluster` or
//!   `weighted_clusters`. It may carry its own `fault`, overriding the
//!   listener's.
//! - A cluster is EDS (`eds_service_name` optional), `dns` (LOGICAL_DNS
//!   `host:port`) or `aggregate`. `lb_policy` is `round_robin` (default),
//!   `ring_hash` or `least_request`; `max_requests` sets circuit breaking,
//!   `lrs: true` reports load to this server.
//! - Endpoints are named by cluster (or EDS service name): `addresses` in
//!   one locality, or `localities` with weights and priorities; `drops`
//!   lists `{"category", "per_million"}`.

use prost::Message;
use serde_json::Value;

use super::Store;
use crate::pb::envoy::config::cluster::v3 as cluster_pb;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::endpoint::v3 as endpoint_pb;
use crate::pb::envoy::config::listener::v3 as listener_pb;
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::extensions::filters::common::fault::v3 as common_fault_pb;
use crate::pb::envoy::extensions::filters::http::fault::v3 as fault_pb;
use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use crate::pb::envoy::r#type::v3 as type_pb;
use crate::resource::ResourceType;

/// A scenario that could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid scenario: {0}")]
pub struct ScenarioError(String);

fn err(msg: impl Into<String>) -> ScenarioError {
    ScenarioError(msg.into())
}

/// The resources of a scenario, ready to serve.
#[derive(Debug, Clone, Default)]
pub struct Scenario {
    resources: Vec<(ResourceType, String, prost_types::Any)>,
}

fn any<M: Message>(type_name: &str, m: &M) -> prost_types::Any {
    prost_types::Any {
        type_url: format!("type.googleapis.com/{type_name}"),
        value: m.encode_to_vec(),
    }
}

fn str_of<'a>(v: &'a Value, key: &str, what: &str) -> Result<&'a str, ScenarioError> {
    v.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| err(format!("{what} needs a {key:?} string")))
}

fn list<'a>(v: &'a Value, key: &str) -> Result<&'a [Value], ScenarioError> {
    match v.get(key) {
        None => Ok(&[]),
        Some(Value::Array(a)) => Ok(a),
        Some(_) => Err(err(format!("{key:?} must be an array"))),
    }
}

fn percent(v: &Value) -> Option<type_pb::FractionalPercent> {
    let p = v.get("percent").and_then(Value::as_u64).unwrap_or(100);
    Some(type_pb::FractionalPercent {
        numerator: p.min(100) as u32,
        denominator: type_pb::fractional_percent::DenominatorType::Hundred as i32,
    })
}

fn fault(v: &Value) -> Result<prost_types::Any, ScenarioError> {
    let mut f = fault_pb::HttpFault::default();
    if let Some(a) = v.get("abort") {
        use fault_pb::fault_abort::ErrorType;
        let error_type = if let Some(c) = a.get("grpc_status").and_then(Value::as_u64) {
            ErrorType::GrpcStatus(c as u32)
        } else if let Some(h) = a.get("http_status").and_then(Value::as_u64) {
            ErrorType::HttpStatus(h as u32)
        } else {
            return Err(err("fault.abort needs grpc_status or http_status"));
        };
        f.abort = Some(fault_pb::FaultAbort {
            percentage: percent(a),
            error_type: Some(error_type),
            ..Default::default()
        });
    }
    if let Some(d) = v.get("delay") {
        let ms = d
            .get("fixed_ms")
            .and_then(Value::as_u64)
            .ok_or_else(|| err("fault.delay needs fixed_ms"))?;
        f.delay = Some(common_fault_pb::FaultDelay {
            percentage: percent(d),
            fault_delay_secifier: Some(
                common_fault_pb::fault_delay::FaultDelaySecifier::FixedDelay(
                    prost_types::Duration {
                        seconds: (ms / 1000) as i64,
                        nanos: ((ms % 1000) * 1_000_000) as i32,
                    },
                ),
            ),
        });
    }
    Ok(any("envoy.extensions.filters.http.fault.v3.HTTPFault", &f))
}

fn ads() -> core_pb::ConfigSource {
    core_pb::ConfigSource {
        config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Ads(
            Default::default(),
        )),
        ..Default::default()
    }
}

fn listener(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
    let name = str_of(v, "name", "a listener")?;
    let route = str_of(v, "route_config", "a listener")?;
    let mut filters = Vec::new();
    if let Some(f) = v.get("fault") {
        filters.push(hcm_pb::HttpFilter {
            name: "fault".into(),
            config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(fault(f)?)),
            ..Default::default()
        });
    }
    filters.push(hcm_pb::HttpFilter {
        name: "router".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            "envoy.extensions.filters.http.router.v3.Router",
            &crate::pb::envoy::extensions::filters::http::router::v3::Router::default(),
        ))),
        ..Default::default()
    });
    let hcm = hcm_pb::HttpConnectionManager {
        route_specifier: Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(
            hcm_pb::Rds {
                config_source: Some(ads()),
                route_config_name: route.into(),
            },
        )),
        http_filters: filters,
        ..Default::default()
    };
    let l = listener_pb::Listener {
        name: name.into(),
        api_listener: Some(listener_pb::ApiListener {
            api_listener: Some(any(
                "envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
                &hcm,
            )),
        }),
        ..Default::default()
    };
    Ok((name.into(), any("envoy.config.listener.v3.Listener", &l)))
}

fn route(v: &Value) -> Result<route_pb::Route, ScenarioError> {
    use route_pb::route_match::PathSpecifier;
    let path = match (
        v.get("path").and_then(Value::as_str),
        v.get("prefix").and_then(Value::as_str),
    ) {
        (Some(p), _) => PathSpecifier::Path(p.into()),
        (None, Some(p)) => PathSpecifier::Prefix(p.into()),
        (None, None) => PathSpecifier::Prefix("/".into()),
    };
    let mut headers = Vec::new();
    for h in list(v, "headers")? {
        let name = str_of(h, "name", "a header matcher")?;
        use matcher_pb::string_matcher::MatchPattern;
        let spec = if let Some(e) = h.get("exact").and_then(Value::as_str) {
            route_pb::header_matcher::HeaderMatchSpecifier::StringMatch(matcher_pb::StringMatcher {
                ignore_case: false,
                match_pattern: Some(MatchPattern::Exact(e.into())),
            })
        } else if let Some(p) = h.get("prefix").and_then(Value::as_str) {
            route_pb::header_matcher::HeaderMatchSpecifier::StringMatch(matcher_pb::StringMatcher {
                ignore_case: false,
                match_pattern: Some(MatchPattern::Prefix(p.into())),
            })
        } else if let Some(p) = h.get("present").and_then(Value::as_bool) {
            route_pb::header_matcher::HeaderMatchSpecifier::PresentMatch(p)
        } else {
            return Err(err(format!(
                "header matcher {name:?} needs exact, prefix or present"
            )));
        };
        headers.push(route_pb::HeaderMatcher {
            name: name.into(),
            header_match_specifier: Some(spec),
            ..Default::default()
        });
    }
    use route_pb::route_action::ClusterSpecifier;
    let clusters = if let Some(c) = v.get("cluster").and_then(Value::as_str) {
        ClusterSpecifier::Cluster(c.into())
    } else if let Some(Value::Object(w)) = v.get("weighted_clusters") {
        ClusterSpecifier::WeightedClusters(route_pb::WeightedCluster {
            clusters: w
                .iter()
                .map(|(name, weight)| route_pb::weighted_cluster::ClusterWeight {
                    name: name.clone(),
                    weight: Some(weight.as_u64().unwrap_or(0) as u32),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
    } else {
        return Err(err("a route needs cluster or weighted_clusters"));
    };
    let mut typed_per_filter_config = std::collections::HashMap::new();
    if let Some(f) = v.get("fault") {
        typed_per_filter_config.insert("fault".to_owned(), fault(f)?);
    }
    Ok(route_pb::Route {
        r#match: Some(route_pb::RouteMatch {
            path_specifier: Some(path),
            headers,
            ..Default::default()
        }),
        action: Some(route_pb::route::Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(clusters),
            ..Default::default()
        })),
        typed_per_filter_config,
        ..Default::default()
    })
}

fn route_config(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
    let name = str_of(v, "name", "a route config")?;
    let mut virtual_hosts = Vec::new();
    for (i, vh) in list(v, "virtual_hosts")?.iter().enumerate() {
        let domains = match vh.get("domains") {
            Some(Value::Array(d)) => d
                .iter()
                .filter_map(|s| s.as_str().map(str::to_owned))
                .collect(),
            _ => vec!["*".to_owned()],
        };
        virtual_hosts.push(route_pb::VirtualHost {
            name: format!("vh{i}"),
            domains,
            routes: list(vh, "routes")?
                .iter()
                .map(route)
                .collect::<Result<_, _>>()?,
            ..Default::default()
        });
    }
    let rc = route_pb::RouteConfiguration {
        name: name.into(),
        virtual_hosts,
        ..Default::default()
    };
    Ok((
        name.into(),
        any("envoy.config.route.v3.RouteConfiguration", &rc),
    ))
}

fn socket(addr: &str) -> Result<core_pb::Address, ScenarioError> {
    let (host, port) = addr
        .rsplit_once(':')
        .ok_or_else(|| err(format!("{addr:?} is not host:port")))?;
    let port: u32 = port
        .parse()
        .map_err(|_| err(format!("{addr:?} has a bad port")))?;
    Ok(core_pb::Address {
        address: Some(core_pb::address::Address::SocketAddress(
            core_pb::SocketAddress {
                address: host.trim_start_matches('[').trim_end_matches(']').into(),
                port_specifier: Some(core_pb::socket_address::PortSpecifier::PortValue(port)),
                ..Default::default()
            },
        )),
    })
}

fn lb_endpoint(addr: &str) -> Result<endpoint_pb::LbEndpoint, ScenarioError> {
    Ok(endpoint_pb::LbEndpoint {
        host_identifier: Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(
            endpoint_pb::Endpoint {
                address: Some(socket(addr)?),
                ..Default::default()
            },
        )),
        ..Default::default()
    })
}

fn addresses(v: &Value) -> Result<Vec<endpoint_pb::LbEndpoint>, ScenarioError> {
    list(v, "addresses")?
        .iter()
        .map(|a| {
            let a = a.as_str().ok_or_else(|| err("addresses must be strings"))?;
            lb_endpoint(a)
        })
        .collect()
}

fn cluster(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
    use cluster_pb::cluster::{ClusterDiscoveryType, DiscoveryType, LbPolicy};
    let name = str_of(v, "name", "a cluster")?;
    let mut c = cluster_pb::Cluster {
        name: name.into(),
        ..Default::default()
    };
    if let Some(children) = v.get("aggregate") {
        let clusters = children
            .as_array()
            .ok_or_else(|| err("aggregate must be an array"))?
            .iter()
            .filter_map(|s| s.as_str().map(str::to_owned))
            .collect();
        c.cluster_discovery_type = Some(ClusterDiscoveryType::ClusterType(
            cluster_pb::cluster::CustomClusterType {
                name: "envoy.clusters.aggregate".into(),
                typed_config: Some(any(
                    "envoy.extensions.clusters.aggregate.v3.ClusterConfig",
                    &crate::pb::envoy::extensions::clusters::aggregate::v3::ClusterConfig {
                        clusters,
                    },
                )),
            },
        ));
    } else if let Some(hp) = v.get("dns").and_then(Value::as_str) {
        c.cluster_discovery_type =
            Some(ClusterDiscoveryType::Type(DiscoveryType::LogicalDns as i32));
        c.load_assignment = Some(endpoint_pb::ClusterLoadAssignment {
            cluster_name: name.into(),
            endpoints: vec![endpoint_pb::LocalityLbEndpoints {
                lb_endpoints: vec![lb_endpoint(hp)?],
                load_balancing_weight: Some(1),
                ..Default::default()
            }],
            ..Default::default()
        });
    } else {
        c.cluster_discovery_type = Some(ClusterDiscoveryType::Type(DiscoveryType::Eds as i32));
        c.eds_cluster_config = Some(cluster_pb::cluster::EdsClusterConfig {
            eds_config: Some(ads()),
            service_name: v
                .get("eds_service_name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .into(),
            ..Default::default()
        });
    }
    c.lb_policy = match v
        .get("lb_policy")
        .and_then(Value::as_str)
        .unwrap_or("round_robin")
    {
        "round_robin" => LbPolicy::RoundRobin,
        "ring_hash" => LbPolicy::RingHash,
        "least_request" => LbPolicy::LeastRequest,
        other => return Err(err(format!("unknown lb_policy {other:?}"))),
    } as i32;
    if let Some(m) = v.get("max_requests").and_then(Value::as_u64) {
        c.circuit_breakers = Some(cluster_pb::CircuitBreakers {
            thresholds: vec![cluster_pb::circuit_breakers::Thresholds {
                max_requests: Some(m as u32),
                ..Default::default()
            }],
            ..Default::default()
        });
    }
    if v.get("lrs").and_then(Value::as_bool) == Some(true) {
        c.lrs_server = Some(core_pb::ConfigSource {
            config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Self_(
                Default::default(),
            )),
            ..Default::default()
        });
    }
    Ok((name.into(), any("envoy.config.cluster.v3.Cluster", &c)))
}

fn endpoints(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
    let name = str_of(v, "name", "endpoints")?;
    let mut localities = Vec::new();
    if v.get("addresses").is_some() {
        localities.push(endpoint_pb::LocalityLbEndpoints {
            locality: Some(core_pb::Locality::default()),
            lb_endpoints: addresses(v)?,
            load_balancing_weight: Some(1),
            ..Default::default()
        });
    }
    for l in list(v, "localities")? {
        localities.push(endpoint_pb::LocalityLbEndpoints {
            locality: Some(core_pb::Locality {
                region: l.get("region").and_then(Value::as_str).unwrap_or_default().into(),
                zone: l.get("zone").and_then(Value::as_str).unwrap_or_default().into(),
                sub_zone: String::new(),
            }),
            lb_endpoints: addresses(l)?,
            load_balancing_weight: Some(l.get("weight").and_then(Value::as_u64).unwrap_or(1) as u32),
            priority: l.get("priority").and_then(Value::as_u64).unwrap_or(0) as u32,
            ..Default::default()
        });
    }
    let drop_overloads = list(v, "drops")?
        .iter()
        .map(|d| {
            Ok(endpoint_pb::cluster_load_assignment::policy::DropOverload {
                category: str_of(d, "category", "a drop")?.into(),
                drop_percentage: Some(type_pb::FractionalPercent {
                    numerator: d.get("per_million").and_then(Value::as_u64).unwrap_or(0) as u32,
                    denominator: type_pb::fractional_percent::DenominatorType::Million as i32,
                }),
            })
        })
        .collect::<Result<Vec<_>, ScenarioError>>()?;
    let cla = endpoint_pb::ClusterLoadAssignment {
        cluster_name: name.into(),
        endpoints: localities,
        policy: (!drop_overloads.is_empty()).then(|| {
            endpoint_pb::cluster_load_assignment::Policy {
                drop_overloads,
                ..Default::default()
            }
        }),
        ..Default::default()
    };
    Ok((
        name.into(),
        any("envoy.config.endpoint.v3.ClusterLoadAssignment", &cla),
    ))
}

impl Scenario {
    /// Reads a scenario.
    pub fn from_json(text: &str) -> Result<Self, ScenarioError> {
        let v: Value = serde_json::from_str(text).map_err(|e| err(e.to_string()))?;
        let mut resources = Vec::new();
        let mut add = |ty, (name, any): (String, prost_types::Any)| resources.push((ty, name, any));
        for l in list(&v, "listeners")? {
            add(ResourceType::Listener, listener(l)?);
        }
        for r in list(&v, "route_configs")? {
            add(ResourceType::RouteConfiguration, route_config(r)?);
        }
        for c in list(&v, "clusters")? {
            add(ResourceType::Cluster, cluster(c)?);
        }
        for e in list(&v, "endpoints")? {
            add(ResourceType::ClusterLoadAssignment, endpoints(e)?);
        }
        Ok(Scenario { resources })
    }

    pub(super) fn apply(&self, store: &Store) {
        for (ty, name, any) in &self.resources {
            store.set(*ty, name, any.clone());
        }
    }
}

#[cfg(test)]
mod tests {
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
      "endpoints": [{"name": "a", "addresses": ["127.0.0.1:8081", "[::1]:8082"],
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
                "cluster or weighted",
            ),
            (
                r#"{"clusters": [{"name": "c", "lb_policy": "maglev"}]}"#,
                "unknown lb_policy",
            ),
            (
                r#"{"endpoints": [{"name": "e", "addresses": ["nope"]}]}"#,
                "host:port",
            ),
        ] {
            let e = Scenario::from_json(text).unwrap_err().to_string();
            assert!(e.contains(want), "{text}: {e}");
        }
    }
}
