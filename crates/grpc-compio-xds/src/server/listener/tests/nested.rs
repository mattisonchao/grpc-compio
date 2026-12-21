//! Errors in nested and composite filter configs, and where they are reported.

#[allow(clippy::wildcard_imports)]
use super::*;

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
