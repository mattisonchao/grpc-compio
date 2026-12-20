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
        ignore_sni: false,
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

#[test]
fn a_full_listener() {
    let l = server_listener(
        "grpc/server?xds.resource.listening_address=0.0.0.0:443",
        "0.0.0.0",
        443,
        vec![
            chain(
                "inline",
                ports(&[1]),
                &hcm_inline(
                    route_config("rc", vec![serve_prefix("/")]),
                    vec![rbac_filter("authz", false, &["/a.S/M"]), router()],
                ),
            ),
            {
                let mut c = chain("tls", ports(&[2]), &hcm_rds("routes", vec![router()]));
                c.transport_socket = Some(tls_socket(Some("id"), Some("roots"), true));
                c
            },
        ],
        Some(chain("default", None, &simple())),
    );
    let s = check(l).unwrap();
    assert_eq!(s.address, "0.0.0.0".parse::<IpAddr>().unwrap());
    assert_eq!(s.port, 443);
    assert_eq!(s.filter_chains.len(), 2);
    let inline = &s.filter_chains[0];
    assert_eq!(inline.matcher.source_ports, [1]);
    assert!(inline.tls.is_none());
    assert!(matches!(inline.http.routes, RouteSource::Inline(_)));
    assert_eq!(inline.http.http_filters.len(), 2);
    assert!(matches!(
        &inline.http.http_filters[0].config,
        ServerFilterConfig::Rbac(r) if r.policy.is_some()
    ));
    assert_eq!(
        inline.http.http_filters[1].config,
        ServerFilterConfig::Router
    );
    let tls = s.filter_chains[1].tls.as_ref().unwrap();
    assert_eq!(tls.identity.instance_name, "id");
    assert_eq!(tls.client_roots.as_ref().unwrap().instance_name, "roots");
    assert!(tls.require_client_certificate);
    assert_eq!(
        s.filter_chains[1].http.routes,
        RouteSource::Rds("routes".into())
    );
    assert!(s.default_filter_chain.is_some());
}

#[test]
fn listener_level_errors() {
    let mut l = server_listener("l", "0.0.0.0", 1, vec![], None);
    l.listener_filters.push(Default::default());
    check_err(l, "listener_filters");
    let mut l = server_listener("l", "0.0.0.0", 1, vec![], None);
    l.use_original_dst = Some(true);
    check_err(l, "use_original_dst");
    check_err(
        server_listener("l", "not-an-ip", 1, vec![], None),
        "invalid IP",
    );
    let mut udp = server_listener("l", "0.0.0.0", 1, vec![], None);
    if let Some(core_pb::address::Address::SocketAddress(sa)) =
        udp.address.as_mut().and_then(|a| a.address.as_mut())
    {
        sa.protocol = core_pb::socket_address::Protocol::Udp as i32;
    }
    check_err(udp, "not TCP");
    // No chains at all is valid: no connection is served.
    let empty = check(server_listener("l", "::", 0, vec![], None)).unwrap();
    assert!(empty.filter_chains.is_empty() && empty.default_filter_chain.is_none());
}

#[test]
fn overlapping_chains_are_refused() {
    let l = server_listener(
        "l",
        "0.0.0.0",
        1,
        vec![
            chain("a", ports(&[1, 2]), &simple()),
            chain("b", ports(&[2, 3]), &simple()),
        ],
        None,
    );
    check_err(l, "overlapping");
    // The default chain doesn't count.
    let l = server_listener(
        "l",
        "0.0.0.0",
        1,
        vec![chain("a", None, &simple())],
        Some(chain("d", None, &simple())),
    );
    check(l).unwrap();
}

#[test]
fn chain_errors() {
    let one = |c: listener_pb::FilterChain, want: &str| {
        check_err(server_listener("l", "0.0.0.0", 1, vec![c], None), want);
    };
    let mut two = chain("c", None, &simple());
    two.filters.push(two.filters[0].clone());
    one(two, "exactly one HttpConnectionManager");
    let mut none = chain("c", None, &simple());
    none.filters.clear();
    one(none, "exactly one HttpConnectionManager");
    let mut other = chain("c", None, &simple());
    other.filters[0].config_type = Some(listener_pb::filter::ConfigType::TypedConfig(any(
        "envoy.extensions.filters.network.tcp_proxy.v3.TcpProxy",
        &core_pb::Locality::default(),
    )));
    one(other, "unsupported network filter");
    let mut bad_cidr = chain("c", None, &simple());
    bad_cidr.filter_chain_match = Some(listener_pb::FilterChainMatch {
        prefix_ranges: vec![core_pb::CidrRange {
            address_prefix: "x".into(),
            prefix_len: Some(8),
        }],
        ..Default::default()
    });
    one(bad_cidr, "invalid address");
}

#[test]
fn http_connection_manager_errors() {
    let with = |hcm: hcm_pb::HttpConnectionManager, want: &str| {
        check_err(
            server_listener("l", "0.0.0.0", 1, vec![chain("c", None, &hcm)], None),
            want,
        );
    };
    let routes = || route_config("rc", vec![serve_prefix("/")]);
    with(
        hcm_inline(routes(), vec![]),
        "the last filter must be the router",
    );
    with(
        hcm_inline(routes(), vec![router(), rbac_filter("r", false, &["/x"])]),
        "terminal filter is not last",
    );
    with(
        hcm_inline(routes(), vec![rbac_filter("r", false, &["/x"])]),
        "the last filter must be the router",
    );
    with(
        hcm_inline(
            routes(),
            vec![
                rbac_filter("x", false, &["/x"]),
                rbac_filter("x", true, &["/x"]),
                router(),
            ],
        ),
        "duplicate filter name",
    );
    let unknown = hcm_pb::HttpFilter {
        name: "fault".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            "envoy.extensions.filters.http.fault.v3.HTTPFault",
            &core_pb::Locality::default(),
        ))),
        ..Default::default()
    };
    with(
        hcm_inline(routes(), vec![unknown.clone(), router()]),
        "unsupported filter type",
    );
    let optional = hcm_pb::HttpFilter {
        is_optional: true,
        ..unknown
    };
    let ok = check(server_listener(
        "l",
        "0.0.0.0",
        1,
        vec![chain(
            "c",
            None,
            &hcm_inline(routes(), vec![optional, router()]),
        )],
        None,
    ))
    .unwrap();
    assert_eq!(ok.filter_chains[0].http.http_filters.len(), 1);
    let mut xff = hcm_inline(routes(), vec![router()]);
    xff.xff_num_trusted_hops = 1;
    with(xff, "xff_num_trusted_hops");
    let mut no_routes = hcm_inline(routes(), vec![router()]);
    no_routes.route_specifier = None;
    with(no_routes, "no route_specifier");
}

#[test]
fn tls_errors() {
    let with = |socket: core_pb::TransportSocket, want: &str| {
        let mut c = chain("c", None, &simple());
        c.transport_socket = Some(socket);
        check_err(server_listener("l", "0.0.0.0", 1, vec![c], None), want);
    };
    with(tls_socket(None, None, false), "identity is required");
    with(
        tls_socket(Some("missing"), None, false),
        "not in the bootstrap",
    );
    with(
        tls_socket(Some("id"), Some("missing"), false),
        "not in the bootstrap",
    );
    with(
        tls_socket(Some("id"), None, true),
        "require_client_certificate",
    );
    let mut renamed = tls_socket(Some("id"), None, false);
    renamed.name = "raw".into();
    with(renamed, "unsupported transport socket");
    let edit = |f: &dyn Fn(&mut tls_pb::DownstreamTlsContext)| {
        let mut socket = tls_socket(Some("id"), Some("roots"), false);
        let Some(core_pb::transport_socket::ConfigType::TypedConfig(a)) = &mut socket.config_type
        else {
            unreachable!()
        };
        let mut ctx = tls_pb::DownstreamTlsContext::decode(a.value.as_slice()).unwrap();
        f(&mut ctx);
        a.value = ctx.encode_to_vec();
        socket
    };
    with(edit(&|c| c.require_sni = Some(true)), "require_sni");
    with(
        edit(&|c| {
            c.ocsp_staple_policy =
                tls_pb::downstream_tls_context::OcspStaplePolicy::StrictStapling as i32
        }),
        "ocsp_staple_policy",
    );
    with(
        edit(&|c| {
            if let Some(tls_pb::common_tls_context::ValidationContextType::ValidationContext(vc)) =
                c.common_tls_context
                    .as_mut()
                    .unwrap()
                    .validation_context_type
                    .as_mut()
            {
                vc.match_subject_alt_names.push(Default::default());
            }
        }),
        "SAN matchers",
    );
    // Plain TLS with no client certificates, and optional ones, are fine.
    for socket in [
        tls_socket(Some("id"), None, false),
        tls_socket(Some("id"), Some("roots"), false),
    ] {
        let mut c = chain("c", None, &simple());
        c.transport_socket = Some(socket);
        check(server_listener("l", "0.0.0.0", 1, vec![c], None)).unwrap();
    }
}

#[test]
fn client_listeners_still_decode_as_client_listeners() {
    let client = crate::resource::listener::tests::listener_pb(
        "client",
        &crate::resource::listener::tests::hcm_rds("r"),
    );
    let (_, r) = crate::resource::listener::decode_any(&client.encode_to_vec(), &ctx()).unwrap();
    assert!(
        r.unwrap()
            .downcast_ref::<crate::resource::listener::Listener>()
            .is_some()
    );
}

#[test]
fn routes_keep_rbac_overrides_and_the_non_forwarding_action() {
    let mut route = serve_prefix("/");
    route.typed_per_filter_config.insert(
        "authz".into(),
        any(
            crate::server::rbac::RBAC_PER_ROUTE_TYPE,
            &rbac_filter_pb::RbacPerRoute {
                rbac: Some(rbac_filter_pb::Rbac {
                    rules: Some(rbac_rules(true, &["/a.S/M"])),
                    ..Default::default()
                }),
            },
        ),
    );
    let mut forward = serve_prefix("/x");
    forward.action = Some(route_pb::route::Action::Route(route_pb::RouteAction {
        cluster_specifier: Some(route_pb::route_action::ClusterSpecifier::Cluster(
            "c".into(),
        )),
        ..Default::default()
    }));
    let rc =
        crate::resource::route::validate(route_config("rc", vec![route, forward]), &ctx()).unwrap();
    let routes = &rc.virtual_hosts[0].routes;
    assert!(routes[0].non_forwarding_action);
    assert!(!routes[1].non_forwarding_action);
    match routes[0].filter_overrides.get("authz") {
        Some(crate::resource::filter::FilterOverride::Config(
            crate::resource::filter::HttpFilterConfig::Rbac(r),
        )) => assert!(r.policy.is_some()),
        other => panic!("{other:?}"),
    }
}

#[test]
fn filters_a_server_cannot_run_are_refused() {
    let routes = || route_config("rc", vec![serve_prefix("/")]);
    let with = |filter: hcm_pb::HttpFilter| {
        server_listener(
            "l",
            "0.0.0.0",
            1,
            vec![chain(
                "c",
                None,
                &hcm_inline(routes(), vec![filter, router()]),
            )],
            None,
        )
    };
    // A client-only filter (fault injection) is unknown to servers.
    let fault = hcm_pb::HttpFilter {
        name: "fault".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            crate::resource::filter::FAULT_TYPE,
            &crate::pb::envoy::extensions::filters::http::fault::v3::HttpFault::default(),
        ))),
        ..Default::default()
    };
    check_err(with(fault), "unsupported filter type");
    // Config discovery: refused unless optional.
    let discovered = hcm_pb::HttpFilter {
        name: "ecds".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::ConfigDiscovery(
            Default::default(),
        )),
        ..Default::default()
    };
    check_err(with(discovered.clone()), "config_discovery");
    let optional = hcm_pb::HttpFilter {
        is_optional: true,
        ..discovered
    };
    assert_eq!(
        check(with(optional)).unwrap().filter_chains[0]
            .http
            .http_filters
            .len(),
        1
    );
    // An RBAC filter whose config is invalid is refused even when optional.
    let mut bad = rbac_filter("authz", false, &["/x"]);
    if let Some(hcm_pb::http_filter::ConfigType::TypedConfig(a)) = &mut bad.config_type {
        a.value = vec![0xff, 0xff];
    }
    bad.is_optional = true;
    check_err(with(bad), "cannot decode RBAC");
    // A network filter other than the connection manager.
    let mut two = chain("c", None, &hcm_inline(routes(), vec![router()]));
    two.filters.insert(
        0,
        listener_pb::Filter {
            name: "proxy".into(),
            config_type: two.filters[0].config_type.clone(),
        },
    );
    check_err(
        server_listener("l", "0.0.0.0", 1, vec![two], None),
        "exactly one HttpConnectionManager",
    );
}

#[test]
fn chains_that_overlap_once_normalized_are_refused() {
    let prefix = |ip: &str, len: u32| {
        Some(listener_pb::FilterChainMatch {
            prefix_ranges: vec![core_pb::CidrRange {
                address_prefix: ip.into(),
                prefix_len: Some(len),
            }],
            ..Default::default()
        })
    };
    let l = server_listener(
        "l",
        "0.0.0.0",
        1,
        vec![
            chain("a", prefix("10.1.2.3", 8), &simple()),
            chain("b", prefix("10.0.0.0", 8), &simple()),
        ],
        None,
    );
    check_err(l, "overlapping");
    // An out-of-range prefix length is clamped: /40 is /32.
    let l = server_listener(
        "l",
        "0.0.0.0",
        1,
        vec![
            chain("a", prefix("10.0.0.1", 40), &simple()),
            chain("b", prefix("10.0.0.1", 32), &simple()),
        ],
        None,
    );
    check_err(l, "overlapping");
    // A missing prefix length is 0, which is not the same as no prefix.
    let none = Some(listener_pb::FilterChainMatch {
        prefix_ranges: vec![core_pb::CidrRange {
            address_prefix: "0.0.0.0".into(),
            prefix_len: None,
        }],
        ..Default::default()
    });
    check(server_listener(
        "l",
        "0.0.0.0",
        1,
        vec![chain("a", none, &simple()), chain("b", None, &simple())],
        None,
    ))
    .unwrap();
}

#[test]
fn ipv6_listeners() {
    let s = check(server_listener(
        "l",
        "::",
        443,
        vec![chain("a", None, &simple())],
        None,
    ))
    .unwrap();
    assert_eq!(s.address, "::".parse::<IpAddr>().unwrap());
    check_err(
        server_listener("l", "[::]", 443, vec![], None),
        "invalid IP",
    );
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

/// An address that is not a TCP socket address with a port value is
/// refused.
#[test]
fn addresses_need_a_socket_address_and_a_port_value() {
    let mut pipe = server_listener("l", "0.0.0.0", 1, vec![], None);
    pipe.address = Some(core_pb::Address {
        address: Some(core_pb::address::Address::Pipe(core_pb::Pipe {
            path: "/tmp/sock".into(),
            ..Default::default()
        })),
    });
    check_err(pipe, "not a socket address");
    let mut named = server_listener("l", "0.0.0.0", 1, vec![], None);
    if let Some(core_pb::address::Address::SocketAddress(sa)) =
        named.address.as_mut().and_then(|a| a.address.as_mut())
    {
        sa.port_specifier = Some(core_pb::socket_address::PortSpecifier::NamedPort(
            "grpc".into(),
        ));
    }
    check_err(named, "no port_value");
}

/// An invalid default filter chain makes the listener invalid, and says
/// where.
#[test]
fn an_invalid_default_chain_is_refused() {
    let mut bad = chain("d", None, &simple());
    bad.filters.clear();
    let err = check(server_listener("l", "0.0.0.0", 1, vec![], Some(bad))).unwrap_err();
    assert!(err.to_string().contains("default_filter_chain"), "{err}");
}

/// Filter chain matches with an unknown source type or invalid source
/// ranges are refused.
#[test]
fn filter_chain_match_errors() {
    let one = |m: listener_pb::FilterChainMatch, want: &str| {
        let mut c = chain("c", None, &simple());
        c.filter_chain_match = Some(m);
        check_err(server_listener("l", "0.0.0.0", 1, vec![c], None), want);
    };
    one(
        listener_pb::FilterChainMatch {
            source_type: 7,
            ..Default::default()
        },
        "unknown source_type 7",
    );
    let bad = || {
        vec![core_pb::CidrRange {
            address_prefix: "nope".into(),
            prefix_len: Some(8),
        }]
    };
    one(
        listener_pb::FilterChainMatch {
            direct_source_prefix_ranges: bad(),
            ..Default::default()
        },
        "invalid address",
    );
    one(
        listener_pb::FilterChainMatch {
            source_prefix_ranges: bad(),
            ..Default::default()
        },
        "invalid address",
    );
}

/// A network filter without a typed config, or an HCM that doesn't
/// decode, is refused.
#[test]
fn network_filter_config_errors() {
    let one = |c: listener_pb::FilterChain, want: &str| {
        check_err(server_listener("l", "0.0.0.0", 1, vec![c], None), want);
    };
    let mut untyped = chain("c", None, &simple());
    untyped.filters[0].config_type = None;
    one(untyped, "no typed_config");
    let mut garbage = chain("c", None, &simple());
    if let Some(listener_pb::filter::ConfigType::TypedConfig(a)) =
        &mut garbage.filters[0].config_type
    {
        a.value = vec![0xff, 0xff];
    }
    one(garbage, "cannot decode HttpConnectionManager");
}

/// HCM features a server doesn't support, and HTTP filters without a name
/// or a config, are refused.
#[test]
fn more_http_connection_manager_errors() {
    let with = |hcm: hcm_pb::HttpConnectionManager, want: &str| {
        check_err(
            server_listener("l", "0.0.0.0", 1, vec![chain("c", None, &hcm)], None),
            want,
        );
    };
    let routes = || route_config("rc", vec![serve_prefix("/")]);
    let mut detection = hcm_inline(routes(), vec![router()]);
    detection
        .original_ip_detection_extensions
        .push(Default::default());
    with(detection, "original_ip_detection_extensions");
    let mut scoped = hcm_inline(routes(), vec![router()]);
    scoped.route_specifier =
        Some(hcm_pb::http_connection_manager::RouteSpecifier::ScopedRoutes(Default::default()));
    with(scoped, "scoped_routes");
    let mut unnamed = router();
    unnamed.name.clear();
    with(hcm_inline(routes(), vec![unnamed]), "empty filter name");
    let mut untyped = router();
    untyped.config_type = None;
    with(hcm_inline(routes(), vec![untyped]), "no typed_config");
}

/// Transport sockets and TLS contexts a server can't use are refused, each
/// with its reason (gRFC A29).
#[test]
fn unsupported_tls_settings() {
    use tls_pb::common_tls_context::ValidationContextType as V;
    let mut untyped = tls_socket(Some("id"), None, false);
    untyped.config_type = None;
    check_err(with_socket(untyped), "no typed_config");
    let mut upstream = tls_socket(Some("id"), None, false);
    upstream.config_type = Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
        "envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext",
        &tls_pb::UpstreamTlsContext::default(),
    )));
    check_err(with_socket(upstream), "unsupported transport socket config");
    let mut garbage = tls_socket(Some("id"), None, false);
    if let Some(core_pb::transport_socket::ConfigType::TypedConfig(a)) = &mut garbage.config_type {
        a.value = vec![0xff, 0xff];
    }
    check_err(with_socket(garbage), "cannot decode DownstreamTlsContext");
    let cases: Vec<(core_pb::TransportSocket, &str)> = vec![
        (
            tls_edit(|c| c.common_tls_context = None),
            "no common_tls_context",
        ),
        (
            common_edit(|c| c.tls_certificates.push(Default::default())),
            "tls_certificates and SDS",
        ),
        (
            common_edit(|c| {
                c.tls_certificate_sds_secret_configs
                    .push(Default::default())
            }),
            "tls_certificates and SDS",
        ),
        (
            common_edit(|c| c.tls_params = Some(Default::default())),
            "tls_params",
        ),
        (
            common_edit(|c| c.custom_handshaker = Some(Default::default())),
            "custom_handshaker",
        ),
        (
            common_edit(|c| {
                c.validation_context_type =
                    Some(V::ValidationContextSdsSecretConfig(Default::default()))
            }),
            "unsupported validation_context_type",
        ),
        (
            validation_edit(|vc| vc.verify_certificate_spki.push("x".into())),
            "certificate pinning",
        ),
        (
            validation_edit(|vc| vc.verify_certificate_hash.push("x".into())),
            "certificate pinning",
        ),
        (
            validation_edit(|vc| vc.require_signed_certificate_timestamp = Some(true)),
            "require_signed_certificate_timestamp",
        ),
        (
            validation_edit(|vc| vc.crl = Some(Default::default())),
            "crl",
        ),
        (
            validation_edit(|vc| vc.custom_validator_config = Some(Default::default())),
            "custom_validator_config",
        ),
        (
            validation_edit(|vc| vc.match_typed_subject_alt_names.push(Default::default())),
            "SAN matchers",
        ),
        (
            validation_edit(|vc| vc.ca_certificate_provider_instance = None),
            "no ca_certificate_provider_instance",
        ),
    ];
    for (socket, want) in cases {
        check_err(with_socket(socket), want);
    }
}

/// The deprecated provider-instance fields still give the identity and the
/// client roots, and a combined validation context takes either.
#[test]
fn legacy_and_combined_provider_instances() {
    use tls_pb::common_tls_context::ValidationContextType as V;
    let tls_of = |socket| {
        check(with_socket(socket)).unwrap().filter_chains[0]
            .tls
            .clone()
            .unwrap()
    };
    // The legacy identity field.
    let tls = tls_of(common_edit(|c| {
        c.tls_certificate_provider_instance = None;
        c.tls_certificate_certificate_provider_instance = Some(legacy("id"));
    }));
    assert_eq!(tls.identity.instance_name, "id");
    assert_eq!(tls.identity.certificate_name, "legacy");
    // The legacy roots field, on its own.
    let tls = tls_of(common_edit(|c| {
        c.validation_context_type = Some(V::ValidationContextCertificateProviderInstance(legacy(
            "roots",
        )));
    }));
    let roots = tls.client_roots.unwrap();
    assert_eq!(roots.instance_name, "roots");
    assert_eq!(roots.certificate_name, "legacy");
    // Combined: the default context's instance wins over the legacy one.
    let combined = |default: Option<&str>, legacy_roots: Option<&str>| {
        common_edit(|c| {
            c.validation_context_type = Some(V::CombinedValidationContext(
                tls_pb::common_tls_context::CombinedCertificateValidationContext {
                    default_validation_context: Some(tls_pb::CertificateValidationContext {
                        ca_certificate_provider_instance: default.map(|n| {
                            tls_pb::CertificateProviderPluginInstance {
                                instance_name: n.into(),
                                certificate_name: "new".into(),
                            }
                        }),
                        ..Default::default()
                    }),
                    validation_context_certificate_provider_instance: legacy_roots.map(legacy),
                    ..Default::default()
                },
            ));
        })
    };
    let roots = tls_of(combined(Some("roots"), Some("id")))
        .client_roots
        .unwrap();
    assert_eq!(
        (
            roots.instance_name.as_str(),
            roots.certificate_name.as_str()
        ),
        ("roots", "new")
    );
    // A default context without an instance falls back to the legacy one.
    let roots = tls_of(combined(None, Some("roots"))).client_roots.unwrap();
    assert_eq!(
        (
            roots.instance_name.as_str(),
            roots.certificate_name.as_str()
        ),
        ("roots", "legacy")
    );
    // With neither, the default context is incomplete.
    check_err(
        with_socket(combined(None, None)),
        "no ca_certificate_provider_instance",
    );
    // A legacy instance missing from the bootstrap is refused too.
    check_err(
        with_socket(combined(None, Some("missing"))),
        "not in the bootstrap",
    );
}

/// A `TypedStruct` that doesn't decode.
fn bad_typed_struct() -> prost_types::Any {
    prost_types::Any {
        type_url: "type.googleapis.com/xds.type.v3.TypedStruct".into(),
        value: vec![0xff, 0xff],
    }
}

/// Errors from nested configs (extensions, config sources, inline routes,
/// legacy instances) make the listener invalid, and say where.
#[test]
fn nested_errors_say_where() {
    let one = |c: listener_pb::FilterChain, want: &str| {
        check_err(server_listener("l", "0.0.0.0", 1, vec![c], None), want);
    };
    let mut network = chain("c", None, &simple());
    network.filters[0].config_type = Some(listener_pb::filter::ConfigType::TypedConfig(
        bad_typed_struct(),
    ));
    one(network, "cannot decode TypedStruct");
    let mut no_source = hcm_rds("routes", vec![router()]);
    if let Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(rds)) =
        &mut no_source.route_specifier
    {
        rds.config_source = None;
    }
    one(chain("c", None, &no_source), "ConfigSource is missing");
    let mut no_action = serve_prefix("/");
    no_action.action = None;
    one(
        chain(
            "c",
            None,
            &hcm_inline(route_config("rc", vec![no_action]), vec![router()]),
        ),
        "no action",
    );
    let http = hcm_pb::HttpFilter {
        name: "f".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(
            bad_typed_struct(),
        )),
        ..Default::default()
    };
    one(
        chain(
            "c",
            None,
            &hcm_inline(
                route_config("rc", vec![serve_prefix("/")]),
                vec![http, router()],
            ),
        ),
        "cannot decode TypedStruct",
    );
    let mut socket = tls_socket(Some("id"), None, false);
    socket.config_type = Some(core_pb::transport_socket::ConfigType::TypedConfig(
        bad_typed_struct(),
    ));
    check_err(with_socket(socket), "cannot decode TypedStruct");
    check_err(
        with_socket(common_edit(|c| {
            c.tls_certificate_provider_instance = None;
            c.tls_certificate_certificate_provider_instance = Some(legacy("missing"));
        })),
        "not in the bootstrap",
    );
}

/// gRFC A103: servers take composite filters, whose nested filters must be
/// ones servers run.
#[test]
fn composite_filters_hold_server_filters() {
    use crate::resource::composite::EXTENSION_WITH_MATCHER_TYPE;
    use crate::resource::composite::tests::{
        etec, execute, extension, fault_abort, matcher, rbac_deny_all,
    };
    let with = |nested: prost_types::Any| {
        let composite = hcm_pb::HttpFilter {
            name: "composite".into(),
            config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
                EXTENSION_WITH_MATCHER_TYPE,
                &extension(Some(matcher(vec![(
                    "a",
                    execute(vec![etec("n", nested)], None),
                )]))),
            ))),
            ..Default::default()
        };
        server_listener(
            "l",
            "0.0.0.0",
            1,
            vec![chain(
                "c",
                None,
                &hcm_inline(
                    route_config("rc", vec![serve_prefix("/")]),
                    vec![composite, router()],
                ),
            )],
            None,
        )
    };
    let s = check(with(rbac_deny_all())).unwrap();
    assert!(matches!(
        s.filter_chains[0].http.http_filters[0].config,
        ServerFilterConfig::Composite(_)
    ));
    check_err(with(fault_abort()), "not supported on servers");
    // Without GRPC_EXPERIMENTAL_XDS_COMPOSITE_FILTER, an unknown filter.
    let off = DecodeContext {
        certificate_providers: ["id".to_owned(), "roots".to_owned()].into(),
        ..Default::default()
    };
    let err = super::validate(with(rbac_deny_all()), &off).unwrap_err();
    assert!(err.message().contains("unsupported filter type"), "{err}");
}
