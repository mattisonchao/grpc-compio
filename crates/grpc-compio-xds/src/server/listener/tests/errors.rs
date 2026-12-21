//! Listener, address, chain match and network filter errors.

#[allow(clippy::wildcard_imports)]
use super::*;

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
