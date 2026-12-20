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
//!   each with a `percent`. `session` (`{"name", "path", "ttl_sec"}`) adds
//!   a cookie-based stateful session filter (gRFC A55).
//! - A route matches `prefix` (default `/`) or `path`, and `headers`
//!   (`exact`, `prefix` or `present`), and goes to a `cluster` or
//!   `weighted_clusters`. It may carry its own `fault`, overriding the
//!   listener's, a `retry` (`{"on": "unavailable", "num_retries": 2}`), and
//!   `"auto_host_rewrite": true` (gRFC A81).
//! - A cluster is EDS (`eds_service_name` optional), `dns` (LOGICAL_DNS
//!   `host:port`) or `aggregate`. `lb_policy` is `round_robin` (default),
//!   `ring_hash` or `least_request`; `max_requests` sets circuit breaking,
//!   `lrs: true` reports load to this server.
//! - Endpoints are named by cluster (or EDS service name): `addresses` in
//!   one locality (each `"ip:port"`; a list of one endpoint's addresses, the
//!   first then its `additional_addresses`; or `{"address", "hostname"}` to
//!   give the endpoint a hostname), or `localities` with weights and
//!   priorities; `drops` lists `{"category", "per_million"}`.
//! - A server listener (gRFC A36) is for `address` (named by the listener
//!   template `grpc/server?xds.resource.listening_address=<address>`
//!   unless it has a `name`), with one default filter chain: routes in RDS
//!   (`route_config`) or inline (`routes`), an optional `rbac`
//!   (`{"action": "ALLOW"|"DENY", "paths": [...]}`) before the router,
//!   and optional `tls` (`{"identity", "roots", "require_client_certificate"}`,
//!   certificate provider instance names). A server's routes say
//!   `"non_forwarding": true`.
//! - A cluster's `tls` (`{"roots", "identity", "san": [exact...]}`) is its
//!   UpstreamTlsContext, for clients in xDS secure mode (gRFC A29).

use prost::Message;
use serde_json::Value;

use super::Store;
use crate::pb::envoy::config::cluster::v3 as cluster_pb;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::endpoint::v3 as endpoint_pb;
use crate::pb::envoy::config::listener::v3 as listener_pb;
use crate::pb::envoy::config::rbac::v3 as rbac_pb;
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::extensions::filters::common::fault::v3 as common_fault_pb;
use crate::pb::envoy::extensions::filters::http::fault::v3 as fault_pb;
use crate::pb::envoy::extensions::filters::http::rbac::v3 as rbac_filter_pb;
use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;
use crate::pb::envoy::extensions::transport_sockets::tls::v3 as tls_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use crate::pb::envoy::r#type::v3 as type_pb;
use crate::resource::ResourceType;

/// A scenario that could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid scenario: {0}")]
#[must_use]
pub struct ScenarioError(String);

fn err(msg: impl Into<String>) -> ScenarioError {
    ScenarioError(msg.into())
}

/// The resources of a scenario, ready to serve.
#[derive(Debug, Clone, Default)]
pub struct Scenario {
    resources: Vec<(ResourceType, String, prost_types::Any)>,
    lrs_clusters: Vec<String>,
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

/// A StatefulSession filter with a cookie-based session state (gRFC A55).
fn session(v: &Value) -> Result<prost_types::Any, ScenarioError> {
    use crate::pb::envoy::config::core::v3::TypedExtensionConfig;
    use crate::pb::envoy::extensions::filters::http::stateful_session::v3 as ss_pb;
    use crate::pb::envoy::extensions::http::stateful_session::cookie::v3 as cookie_pb;
    let cookie = crate::pb::envoy::r#type::http::v3::Cookie {
        name: str_of(v, "name", "a session")?.to_owned(),
        ttl: v
            .get("ttl_sec")
            .and_then(Value::as_i64)
            .map(|s| prost_types::Duration {
                seconds: s,
                nanos: 0,
            }),
        path: v
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        attributes: vec![],
    };
    let state = any(
        "envoy.extensions.http.stateful_session.cookie.v3.CookieBasedSessionState",
        &cookie_pb::CookieBasedSessionState {
            cookie: Some(cookie),
        },
    );
    Ok(any(
        "envoy.extensions.filters.http.stateful_session.v3.StatefulSession",
        &ss_pb::StatefulSession {
            session_state: Some(TypedExtensionConfig {
                name: "cookie".into(),
                typed_config: Some(state),
            }),
            ..Default::default()
        },
    ))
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
    if let Some(s) = v.get("session") {
        filters.push(hcm_pb::HttpFilter {
            name: "session".into(),
            config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(session(s)?)),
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
    let mut typed_per_filter_config = std::collections::HashMap::new();
    if let Some(f) = v.get("fault") {
        typed_per_filter_config.insert("fault".to_owned(), fault(f)?);
    }
    let r#match = Some(route_pb::RouteMatch {
        path_specifier: Some(path.clone()),
        headers: headers.clone(),
        ..Default::default()
    });
    // A server's route (gRFC A36).
    if v.get("non_forwarding").and_then(Value::as_bool) == Some(true) {
        return Ok(route_pb::Route {
            r#match,
            action: Some(route_pb::route::Action::NonForwardingAction(
                Default::default(),
            )),
            typed_per_filter_config,
            ..Default::default()
        });
    }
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
    } else if let Some(p) = v.get("cluster_specifier_plugin").and_then(Value::as_str) {
        ClusterSpecifier::ClusterSpecifierPlugin(p.into())
    } else {
        return Err(err(
            "a route needs cluster, weighted_clusters, cluster_specifier_plugin or non_forwarding",
        ));
    };
    Ok(route_pb::Route {
        r#match: Some(route_pb::RouteMatch {
            path_specifier: Some(path),
            headers,
            ..Default::default()
        }),
        action: Some(route_pb::route::Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(clusters),
            host_rewrite_specifier: v
                .get("auto_host_rewrite")
                .and_then(Value::as_bool)
                .map(route_pb::route_action::HostRewriteSpecifier::AutoHostRewrite),
            retry_policy: v.get("retry").map(retry_policy).transpose()?,
            ..Default::default()
        })),
        typed_per_filter_config,
        ..Default::default()
    })
}

/// A route's `retry`: `{"on": "unavailable,...", "num_retries": n}`, with a
/// short fixed backoff.
fn retry_policy(v: &Value) -> Result<route_pb::RetryPolicy, ScenarioError> {
    let on = str_of(v, "on", "a retry policy")?;
    let num_retries = v.get("num_retries").and_then(Value::as_u64).unwrap_or(1) as u32;
    let ms = |n: i32| prost_types::Duration {
        seconds: 0,
        nanos: n * 1_000_000,
    };
    Ok(route_pb::RetryPolicy {
        retry_on: on.into(),
        num_retries: Some(num_retries),
        retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
            base_interval: Some(ms(10)),
            max_interval: Some(ms(10)),
        }),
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
    let mut cluster_specifier_plugins = Vec::new();
    for p in list(v, "rls")? {
        cluster_specifier_plugins.push(rls_plugin(p)?);
    }
    let rc = route_pb::RouteConfiguration {
        name: name.into(),
        virtual_hosts,
        cluster_specifier_plugins,
        ..Default::default()
    };
    Ok((
        name.into(),
        any("envoy.config.route.v3.RouteConfiguration", &rc),
    ))
}

/// A route lookup (RLS) cluster specifier plugin (gRFC A28, A37): one key,
/// from a request header, for every method of one service.
fn rls_plugin(v: &Value) -> Result<route_pb::ClusterSpecifierPlugin, ScenarioError> {
    use crate::pb::grpc::lookup::v1 as rls_pb;
    let text = |key: &str, default: &str| {
        v.get(key)
            .and_then(Value::as_str)
            .unwrap_or(default)
            .to_owned()
    };
    let secs = |seconds| prost_types::Duration { seconds, nanos: 0 };
    let spec = rls_pb::RouteLookupClusterSpecifier {
        route_lookup_config: Some(rls_pb::RouteLookupConfig {
            grpc_keybuilders: vec![rls_pb::GrpcKeyBuilder {
                names: vec![rls_pb::grpc_key_builder::Name {
                    service: text("service", "grpc.testing.TestService"),
                    method: String::new(),
                }],
                headers: vec![rls_pb::NameMatcher {
                    key: text("key", "tenant"),
                    names: vec![text("header", "x-tenant")],
                    required_match: false,
                }],
                ..Default::default()
            }],
            lookup_service: str_of(v, "lookup_service", "an rls plugin")?.to_owned(),
            lookup_service_timeout: Some(secs(2)),
            max_age: Some(secs(300)),
            cache_size_bytes: 10_000,
            default_target: text("default_target", ""),
            ..Default::default()
        }),
    };
    Ok(route_pb::ClusterSpecifierPlugin {
        extension: Some(core_pb::TypedExtensionConfig {
            name: str_of(v, "name", "an rls plugin")?.to_owned(),
            typed_config: Some(any("grpc.lookup.v1.RouteLookupClusterSpecifier", &spec)),
        }),
        is_optional: false,
    })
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

/// An endpoint at `addr`, and at `more` too (`additional_addresses`, gRFC
/// A61), with `hostname` (gRFC A81; empty for none).
fn lb_endpoint(
    addr: &str,
    more: &[&str],
    hostname: &str,
) -> Result<endpoint_pb::LbEndpoint, ScenarioError> {
    let additional_addresses = more
        .iter()
        .map(|a| {
            Ok(endpoint_pb::endpoint::AdditionalAddress {
                address: Some(socket(a)?),
            })
        })
        .collect::<Result<_, ScenarioError>>()?;
    Ok(endpoint_pb::LbEndpoint {
        host_identifier: Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(
            endpoint_pb::Endpoint {
                address: Some(socket(addr)?),
                hostname: hostname.into(),
                additional_addresses,
                ..Default::default()
            },
        )),
        ..Default::default()
    })
}

fn addresses(v: &Value) -> Result<Vec<endpoint_pb::LbEndpoint>, ScenarioError> {
    list(v, "addresses")?
        .iter()
        .map(|a| match a {
            Value::String(a) => lb_endpoint(a, &[], ""),
            Value::Array(list) => {
                let list: Option<Vec<&str>> = list.iter().map(Value::as_str).collect();
                match list.as_deref() {
                    Some([first, more @ ..]) => lb_endpoint(first, more, ""),
                    _ => Err(err("an address is a string, or a list of an endpoint's addresses")),
                }
            }
            Value::Object(_) => lb_endpoint(
                str_of(a, "address", "an endpoint")?,
                &[],
                a.get("hostname").and_then(Value::as_str).unwrap_or(""),
            ),
            _ => Err(err(
                "an address is a string, a list of an endpoint's addresses, or {\"address\", \"hostname\"}",
            )),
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
                lb_endpoints: vec![lb_endpoint(hp, &[], "")?],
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
    if let Some(t) = v.get("tls") {
        let ctx = tls_pb::UpstreamTlsContext {
            common_tls_context: Some(common_tls(t)),
            ..Default::default()
        };
        c.transport_socket = Some(tls_socket(any(
            "envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext",
            &ctx,
        )));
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

/// The router filter, last of every filter list.
fn router() -> hcm_pb::HttpFilter {
    hcm_pb::HttpFilter {
        name: "router".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            "envoy.extensions.filters.http.router.v3.Router",
            &crate::pb::envoy::extensions::filters::http::router::v3::Router::default(),
        ))),
        ..Default::default()
    }
}

/// A certificate provider plugin instance by name.
fn instance(name: &str) -> tls_pb::CertificateProviderPluginInstance {
    tls_pb::CertificateProviderPluginInstance {
        instance_name: name.into(),
        certificate_name: String::new(),
    }
}

/// A TLS transport socket with `config` (an Upstream- or
/// DownstreamTlsContext).
fn tls_socket(config: prost_types::Any) -> core_pb::TransportSocket {
    core_pb::TransportSocket {
        name: "envoy.transport_sockets.tls".into(),
        config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(config)),
    }
}

/// `{"identity": instance, "roots": instance, "san": [exact...]}` as a
/// CommonTlsContext.
fn common_tls(v: &Value) -> tls_pb::CommonTlsContext {
    let roots = v.get("roots").and_then(Value::as_str).map(|r| {
        #[allow(deprecated)]
        let vc = tls_pb::CertificateValidationContext {
            ca_certificate_provider_instance: Some(instance(r)),
            match_subject_alt_names: v
                .get("san")
                .and_then(Value::as_array)
                .map(|list| {
                    list.iter()
                        .filter_map(Value::as_str)
                        .map(|s| matcher_pb::StringMatcher {
                            ignore_case: false,
                            match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(
                                s.into(),
                            )),
                        })
                        .collect()
                })
                .unwrap_or_default(),
            ..Default::default()
        };
        tls_pb::common_tls_context::ValidationContextType::ValidationContext(vc)
    });
    tls_pb::CommonTlsContext {
        tls_certificate_provider_instance: v.get("identity").and_then(Value::as_str).map(instance),
        validation_context_type: roots,
        ..Default::default()
    }
}

/// `{"action": "ALLOW"|"DENY", "paths": [...]}` as an RBAC HTTP filter.
fn rbac(v: &Value) -> Result<hcm_pb::HttpFilter, ScenarioError> {
    use rbac_pb::rbac::Action;
    let action = match v.get("action").and_then(Value::as_str).unwrap_or("ALLOW") {
        "ALLOW" => Action::Allow,
        "DENY" => Action::Deny,
        other => return Err(err(format!("unknown rbac action {other:?}"))),
    };
    let permissions = list(v, "paths")?
        .iter()
        .filter_map(Value::as_str)
        .map(|p| rbac_pb::Permission {
            rule: Some(rbac_pb::permission::Rule::UrlPath(
                matcher_pb::PathMatcher {
                    rule: Some(matcher_pb::path_matcher::Rule::Path(
                        matcher_pb::StringMatcher {
                            ignore_case: false,
                            match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(
                                p.into(),
                            )),
                        },
                    )),
                },
            )),
        })
        .collect();
    let rules = rbac_pb::Rbac {
        action: action as i32,
        policies: [(
            "paths".to_owned(),
            rbac_pb::Policy {
                permissions,
                principals: vec![rbac_pb::Principal {
                    identifier: Some(rbac_pb::principal::Identifier::Any(true)),
                }],
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    Ok(hcm_pb::HttpFilter {
        name: "rbac".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            "envoy.extensions.filters.http.rbac.v3.RBAC",
            &rbac_filter_pb::Rbac {
                rules: Some(rules),
                ..Default::default()
            },
        ))),
        ..Default::default()
    })
}

/// The listener template's name for `address`, as servers ask for it.
pub(crate) fn server_listener_name(address: &str) -> String {
    format!("grpc/server?xds.resource.listening_address={address}")
}

/// A server-side listener (gRFC A36): one default filter chain.
fn server_listener(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
    let address = str_of(v, "address", "a server listener")?;
    let name = v
        .get("name")
        .and_then(Value::as_str)
        .map_or_else(|| server_listener_name(address), str::to_owned);
    let route_specifier = if let Some(rc) = v.get("route_config").and_then(Value::as_str) {
        hcm_pb::http_connection_manager::RouteSpecifier::Rds(hcm_pb::Rds {
            config_source: Some(ads()),
            route_config_name: rc.into(),
        })
    } else {
        let routes = list(v, "routes")?
            .iter()
            .map(route)
            .collect::<Result<Vec<_>, _>>()?;
        hcm_pb::http_connection_manager::RouteSpecifier::RouteConfig(route_pb::RouteConfiguration {
            name: format!("{name}-routes"),
            virtual_hosts: vec![route_pb::VirtualHost {
                name: "vh".into(),
                domains: vec!["*".into()],
                routes,
                ..Default::default()
            }],
            ..Default::default()
        })
    };
    let mut filters = Vec::new();
    if let Some(r) = v.get("rbac") {
        filters.push(rbac(r)?);
    }
    filters.push(router());
    let hcm = hcm_pb::HttpConnectionManager {
        route_specifier: Some(route_specifier),
        http_filters: filters,
        ..Default::default()
    };
    let transport_socket = v.get("tls").map(|t| {
        let ctx = tls_pb::DownstreamTlsContext {
            common_tls_context: Some(common_tls(t)),
            require_client_certificate: Some(
                t.get("require_client_certificate").and_then(Value::as_bool) == Some(true),
            ),
            ..Default::default()
        };
        tls_socket(any(
            "envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext",
            &ctx,
        ))
    });
    let l = listener_pb::Listener {
        name: name.clone(),
        address: Some(socket(address)?),
        default_filter_chain: Some(listener_pb::FilterChain {
            name: "default".into(),
            filters: vec![listener_pb::Filter {
                name: "hcm".into(),
                config_type: Some(listener_pb::filter::ConfigType::TypedConfig(any(
                    "envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
                    &hcm,
                ))),
            }],
            transport_socket,
            ..Default::default()
        }),
        ..Default::default()
    };
    Ok((name, any("envoy.config.listener.v3.Listener", &l)))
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
        for l in list(&v, "server_listeners")? {
            add(ResourceType::Listener, server_listener(l)?);
        }
        for r in list(&v, "route_configs")? {
            add(ResourceType::RouteConfiguration, route_config(r)?);
        }
        let mut lrs_clusters = Vec::new();
        for c in list(&v, "clusters")? {
            let (name, any) = cluster(c)?;
            if c.get("lrs").and_then(Value::as_bool) == Some(true) {
                lrs_clusters.push(name.clone());
            }
            add(ResourceType::Cluster, (name, any));
        }
        for e in list(&v, "endpoints")? {
            add(ResourceType::ClusterLoadAssignment, endpoints(e)?);
        }
        Ok(Scenario {
            resources,
            lrs_clusters,
        })
    }

    /// The clusters that report load to this control plane (`"lrs": true`),
    /// for an [`LrsServer`](super::LrsServer).
    pub fn lrs_clusters(&self) -> &[String] {
        &self.lrs_clusters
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
}

#[cfg(test)]
mod server_tests {
    use super::*;
    use crate::resource::{DecodeContext, ResourceType};
    use crate::server::listener::{ServerFilterConfig, ServerListener};

    #[test]
    fn server_listeners_validate() {
        let s = Scenario::from_json(
            r#"{
              "server_listeners": [
                {"address": "0.0.0.0:9001",
                 "routes": [{"prefix": "/", "non_forwarding": true}],
                 "rbac": {"action": "DENY", "paths": ["/grpc.testing.TestService/UnaryCall"]},
                 "tls": {"identity": "certs", "roots": "certs", "require_client_certificate": true}},
                {"address": "0.0.0.0:9002", "route_config": "server-rc"}
              ],
              "route_configs": [{"name": "server-rc", "virtual_hosts": [{"routes": [
                {"prefix": "/", "non_forwarding": true}]}]}],
              "clusters": [{"name": "c", "tls": {"roots": "certs", "san": ["spiffe://x"]}}]
            }"#,
        )
        .unwrap();
        let ctx = DecodeContext {
            certificate_providers: ["certs".to_owned()].into(),
            trusted_xds_server: false,
            ..Default::default()
        };
        let mut servers = Vec::new();
        for (ty, name, any) in &s.resources {
            let (decoded, r) = ty.decode(any, &ctx).unwrap();
            assert_eq!(&decoded, name);
            let r = r.unwrap_or_else(|e| panic!("{ty} {name}: {e}"));
            if let Some(l) = r.downcast_ref::<ServerListener>() {
                servers.push(l.clone());
            }
            if *ty == ResourceType::Cluster {
                let c = r
                    .downcast_ref::<crate::resource::cluster::Cluster>()
                    .unwrap();
                assert!(c.upstream_tls.is_some());
            }
        }
        assert_eq!(servers.len(), 2);
        assert_eq!(
            servers[0].name,
            "grpc/server?xds.resource.listening_address=0.0.0.0:9001"
        );
        let chain = servers[0].default_filter_chain.as_ref().unwrap();
        assert!(chain.tls.as_ref().unwrap().require_client_certificate);
        assert!(matches!(
            chain.http.http_filters[0].config,
            ServerFilterConfig::Rbac(_)
        ));
    }
}

#[cfg(test)]
mod rls_tests {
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
        let endpoint =
            |a: &str| format!(r#"{{"endpoints": [{{"name": "e", "addresses": [{a}]}}]}}"#);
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
            route(
                r#"{"prefix": "/", "cluster": "a", "headers": [{"name": "x", "present": true}]}"#,
            ),
            r#"{"clusters": [{"name": "c", "lb_policy": "least_request"}]}"#.to_owned(),
            r#"{"server_listeners": [{"address": "0.0.0.0:1", "rbac": {"action": "ALLOW"},
                "routes": [{"prefix": "/", "cluster": "a"}]}]}"#
                .to_owned(),
        ] {
            assert!(Scenario::from_json(&good).is_ok(), "{good}");
        }
    }
}
