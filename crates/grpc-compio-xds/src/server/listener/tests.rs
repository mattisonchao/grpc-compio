//! Server-side listener validation, case by case from gRFCs A36, A29 and
//! A41. The builders are shared with the server's end-to-end tests.

use super::*;
use crate::pb::envoy::config::rbac::v3 as rbac_pb;
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::extensions::filters::http::rbac::v3 as rbac_filter_pb;
use crate::resource::listener::tests::{ads, router};
use crate::resource::testutil::any;

/// A route configuration whose one virtual host (`*`) has `routes`.
pub(crate) fn route_config(
    name: &str,
    routes: Vec<route_pb::Route>,
) -> route_pb::RouteConfiguration {
    route_pb::RouteConfiguration {
        name: name.into(),
        virtual_hosts: vec![route_pb::VirtualHost {
            name: "vh".into(),
            domains: vec!["*".into()],
            routes,
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// A route for paths starting with `prefix`, with a non-forwarding action.
pub(crate) fn serve_prefix(prefix: &str) -> route_pb::Route {
    route_pb::Route {
        r#match: Some(route_pb::RouteMatch {
            path_specifier: Some(route_pb::route_match::PathSpecifier::Prefix(prefix.into())),
            ..Default::default()
        }),
        action: Some(route_pb::route::Action::NonForwardingAction(
            Default::default(),
        )),
        ..Default::default()
    }
}

/// An RBAC filter allowing only the paths in `allow` (or, with `deny`,
/// denying them).
pub(crate) fn rbac_filter(name: &str, deny: bool, paths: &[&str]) -> hcm_pb::HttpFilter {
    hcm_pb::HttpFilter {
        name: name.into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            RBAC_TYPE,
            &rbac_filter_pb::Rbac {
                rules: Some(rbac_rules(deny, paths)),
                ..Default::default()
            },
        ))),
        ..Default::default()
    }
}

pub(crate) fn rbac_rules(deny: bool, paths: &[&str]) -> rbac_pb::Rbac {
    use crate::pb::envoy::r#type::matcher::v3 as m;
    let permissions = paths
        .iter()
        .map(|p| rbac_pb::Permission {
            rule: Some(rbac_pb::permission::Rule::UrlPath(m::PathMatcher {
                rule: Some(m::path_matcher::Rule::Path(m::StringMatcher {
                    match_pattern: Some(m::string_matcher::MatchPattern::Exact((*p).into())),
                    ignore_case: false,
                })),
            })),
        })
        .collect();
    rbac_pb::Rbac {
        action: if deny {
            rbac_pb::rbac::Action::Deny
        } else {
            rbac_pb::rbac::Action::Allow
        } as i32,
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
    }
}

/// An HTTP connection manager with inline routes and these filters.
pub(crate) fn hcm_inline(
    routes: route_pb::RouteConfiguration,
    filters: Vec<hcm_pb::HttpFilter>,
) -> hcm_pb::HttpConnectionManager {
    hcm_pb::HttpConnectionManager {
        route_specifier: Some(hcm_pb::http_connection_manager::RouteSpecifier::RouteConfig(routes)),
        http_filters: filters,
        ..Default::default()
    }
}

/// An HTTP connection manager whose routes come from RDS `name`.
pub(crate) fn hcm_rds(
    name: &str,
    filters: Vec<hcm_pb::HttpFilter>,
) -> hcm_pb::HttpConnectionManager {
    hcm_pb::HttpConnectionManager {
        route_specifier: Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(
            hcm_pb::Rds {
                config_source: Some(ads()),
                route_config_name: name.into(),
            },
        )),
        http_filters: filters,
        ..Default::default()
    }
}

/// A filter chain with `matcher` and `hcm`.
pub(crate) fn chain(
    name: &str,
    matcher: Option<listener_pb::FilterChainMatch>,
    hcm: &hcm_pb::HttpConnectionManager,
) -> listener_pb::FilterChain {
    listener_pb::FilterChain {
        name: name.into(),
        filter_chain_match: matcher,
        filters: vec![listener_pb::Filter {
            name: "hcm".into(),
            config_type: Some(listener_pb::filter::ConfigType::TypedConfig(any(
                HCM_TYPE, hcm,
            ))),
        }],
        ..Default::default()
    }
}

/// A TLS transport socket with these provider instances.
pub(crate) fn tls_socket(
    identity: Option<&str>,
    roots: Option<&str>,
    require_client_certificate: bool,
) -> core_pb::TransportSocket {
    let instance = |name: &str| tls_pb::CertificateProviderPluginInstance {
        instance_name: name.into(),
        certificate_name: String::new(),
    };
    let common = tls_pb::CommonTlsContext {
        tls_certificate_provider_instance: identity.map(instance),
        validation_context_type: roots.map(|r| {
            tls_pb::common_tls_context::ValidationContextType::ValidationContext(
                tls_pb::CertificateValidationContext {
                    ca_certificate_provider_instance: Some(instance(r)),
                    ..Default::default()
                },
            )
        }),
        ..Default::default()
    };
    core_pb::TransportSocket {
        name: TLS_SOCKET.into(),
        config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
            DOWNSTREAM_TLS_TYPE,
            &tls_pb::DownstreamTlsContext {
                common_tls_context: Some(common),
                require_client_certificate: Some(require_client_certificate),
                ..Default::default()
            },
        ))),
    }
}

/// A server listener for `ip:port` with these chains.
pub(crate) fn server_listener(
    name: &str,
    ip: &str,
    port: u32,
    chains: Vec<listener_pb::FilterChain>,
    default: Option<listener_pb::FilterChain>,
) -> listener_pb::Listener {
    listener_pb::Listener {
        name: name.into(),
        address: Some(core_pb::Address {
            address: Some(core_pb::address::Address::SocketAddress(
                core_pb::SocketAddress {
                    address: ip.into(),
                    port_specifier: Some(core_pb::socket_address::PortSpecifier::PortValue(port)),
                    ..Default::default()
                },
            )),
        }),
        filter_chains: chains,
        default_filter_chain: default,
        ..Default::default()
    }
}

/// The same, as an `Any` for the fake management server.
#[allow(dead_code)] // Used by the server's end-to-end tests.
pub(crate) fn server_listener_any(listener: &listener_pb::Listener) -> prost_types::Any {
    any("envoy.config.listener.v3.Listener", listener)
}

fn ctx() -> DecodeContext {
    DecodeContext {
        certificate_providers: ["id".to_owned(), "roots".to_owned()].into(),
        trusted_xds_server: false,
        experiments: crate::resource::experiments::Experiments::all(),
        allowed_grpc_services: Default::default(),
    }
}

fn check(l: listener_pb::Listener) -> VResult<ServerListener> {
    let bytes = l.encode_to_vec();
    let (name, r) = crate::resource::listener::decode_any(&bytes, &ctx()).unwrap();
    assert_eq!(name, l.name);
    r.map(|any| {
        any.downcast_ref::<ServerListener>()
            .expect("a server listener")
            .clone()
    })
}

fn check_err(l: listener_pb::Listener, want: &str) {
    match check(l) {
        Ok(ok) => panic!("accepted {ok:?}, want {want:?}"),
        Err(err) => assert!(err.message().contains(want), "got {err}, want {want:?}"),
    }
}

fn simple() -> hcm_pb::HttpConnectionManager {
    hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()])
}

fn ports(ports: &[u32]) -> Option<listener_pb::FilterChainMatch> {
    Some(listener_pb::FilterChainMatch {
        source_ports: ports.to_vec(),
        ..Default::default()
    })
}

/// `tls_socket(Some("id"), Some("roots"), false)` with `f` applied to its
/// `DownstreamTlsContext`.
fn tls_edit(f: impl FnOnce(&mut tls_pb::DownstreamTlsContext)) -> core_pb::TransportSocket {
    let mut socket = tls_socket(Some("id"), Some("roots"), false);
    let Some(core_pb::transport_socket::ConfigType::TypedConfig(a)) = &mut socket.config_type
    else {
        unreachable!()
    };
    let mut ctx = tls_pb::DownstreamTlsContext::decode(a.value.as_slice()).unwrap();
    f(&mut ctx);
    a.value = ctx.encode_to_vec();
    socket
}

/// The same, with `f` applied to its `CommonTlsContext`.
fn common_edit(f: impl FnOnce(&mut tls_pb::CommonTlsContext)) -> core_pb::TransportSocket {
    tls_edit(|c| f(c.common_tls_context.as_mut().unwrap()))
}

/// The same, with `f` applied to its `CertificateValidationContext`.
fn validation_edit(
    f: impl FnOnce(&mut tls_pb::CertificateValidationContext),
) -> core_pb::TransportSocket {
    common_edit(|c| match c.validation_context_type.as_mut() {
        Some(tls_pb::common_tls_context::ValidationContextType::ValidationContext(vc)) => f(vc),
        other => panic!("{other:?}"),
    })
}

/// A listener whose one chain has `socket`.
fn with_socket(socket: core_pb::TransportSocket) -> listener_pb::Listener {
    let mut c = chain("c", None, &simple());
    c.transport_socket = Some(socket);
    server_listener("l", "0.0.0.0", 1, vec![c], None)
}

/// A legacy (deprecated) provider instance named `name`.
fn legacy(name: &str) -> tls_pb::common_tls_context::CertificateProviderInstance {
    tls_pb::common_tls_context::CertificateProviderInstance {
        instance_name: name.into(),
        certificate_name: "legacy".into(),
    }
}

mod decode;
mod errors;
mod nested;
mod tls;
