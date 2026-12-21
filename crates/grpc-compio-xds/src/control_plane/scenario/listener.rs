//! Client listeners and route configurations: faults, session affinity, routes, retry policies and RLS plugins.

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) fn fault(v: &Value) -> Result<prost_types::Any, ScenarioError> {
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

pub(super) fn ads() -> core_pb::ConfigSource {
    core_pb::ConfigSource {
        config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Ads(
            Default::default(),
        )),
        ..Default::default()
    }
}

/// A StatefulSession filter with a cookie-based session state (gRFC A55).
pub(super) fn session(v: &Value) -> Result<prost_types::Any, ScenarioError> {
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

pub(super) fn listener(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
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

pub(super) fn route(v: &Value) -> Result<route_pb::Route, ScenarioError> {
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
pub(super) fn retry_policy(v: &Value) -> Result<route_pb::RetryPolicy, ScenarioError> {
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

pub(super) fn route_config(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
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
pub(super) fn rls_plugin(v: &Value) -> Result<route_pb::ClusterSpecifierPlugin, ScenarioError> {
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
