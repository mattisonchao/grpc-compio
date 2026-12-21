//! Server listeners: TLS and RBAC.

#[allow(clippy::wildcard_imports)]
use super::*;

/// The router filter, last of every filter list.
pub(super) fn router() -> hcm_pb::HttpFilter {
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
pub(super) fn instance(name: &str) -> tls_pb::CertificateProviderPluginInstance {
    tls_pb::CertificateProviderPluginInstance {
        instance_name: name.into(),
        certificate_name: String::new(),
    }
}

/// A TLS transport socket with `config` (an Upstream- or
/// DownstreamTlsContext).
pub(super) fn tls_socket(config: prost_types::Any) -> core_pb::TransportSocket {
    core_pb::TransportSocket {
        name: "envoy.transport_sockets.tls".into(),
        config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(config)),
    }
}

/// `{"identity": instance, "roots": instance, "san": [exact...]}` as a
/// CommonTlsContext.
pub(super) fn common_tls(v: &Value) -> tls_pb::CommonTlsContext {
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
pub(super) fn rbac(v: &Value) -> Result<hcm_pb::HttpFilter, ScenarioError> {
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
pub(super) fn server_listener(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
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
