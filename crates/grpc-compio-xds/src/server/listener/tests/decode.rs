//! Decoding server listeners: whole listeners, chains, the HTTP connection manager, TLS, routes and filters.

#[allow(clippy::wildcard_imports)]
use super::*;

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
