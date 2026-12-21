use super::*;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::resource::testutil::{any, dur};

pub(crate) fn router() -> hcm_pb::HttpFilter {
    hcm_pb::HttpFilter {
        name: "router".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            ROUTER_TYPE,
            &crate::pb::envoy::extensions::filters::http::router::v3::Router::default(),
        ))),
        ..Default::default()
    }
}

pub(crate) fn ads() -> core_pb::ConfigSource {
    core_pb::ConfigSource {
        config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Ads(
            Default::default(),
        )),
        ..Default::default()
    }
}

pub(crate) fn hcm_rds(route: &str) -> hcm_pb::HttpConnectionManager {
    hcm_pb::HttpConnectionManager {
        route_specifier: Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(
            hcm_pb::Rds {
                config_source: Some(ads()),
                route_config_name: route.into(),
            },
        )),
        http_filters: vec![router()],
        ..Default::default()
    }
}

pub(crate) fn listener_pb(
    name: &str,
    hcm: &hcm_pb::HttpConnectionManager,
) -> listener_pb::Listener {
    listener_pb::Listener {
        name: name.into(),
        api_listener: Some(listener_pb::ApiListener {
            api_listener: Some(any(HCM_TYPE, hcm)),
        }),
        ..Default::default()
    }
}

fn check(hcm: hcm_pb::HttpConnectionManager) -> VResult<Listener> {
    let bytes = prost::Message::encode_to_vec(&listener_pb("l", &hcm));
    let (name, r) = decode(&bytes, &DecodeContext::default()).unwrap();
    assert_eq!(name, "l");
    r
}

fn check_err(hcm: hcm_pb::HttpConnectionManager, want: &str) {
    let err = check(hcm).unwrap_err();
    assert!(err.message().contains(want), "got {err}, want {want:?}");
}

#[test]
fn rds_listener() {
    let mut hcm = hcm_rds("route-a");
    hcm.common_http_protocol_options = Some(core_pb::HttpProtocolOptions {
        max_stream_duration: Some(dur(5, 0)),
        ..Default::default()
    });
    let l = check(hcm).unwrap();
    assert_eq!(l.name, "l");
    let h = &l.http_connection_manager;
    assert_eq!(h.route_config, RouteSource::Rds("route-a".into()));
    assert_eq!(h.max_stream_duration, Some(Duration::from_secs(5)));
    assert_eq!(
        h.http_filters,
        vec![HttpFilter {
            name: "router".into(),
            config: HttpFilterConfig::Router
        }]
    );
}

#[test]
fn rds_from_self_config_source() {
    let mut hcm = hcm_rds("r");
    if let Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(rds)) =
        &mut hcm.route_specifier
    {
        rds.config_source = Some(core_pb::ConfigSource {
            config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Self_(
                Default::default(),
            )),
            ..Default::default()
        });
    }
    check(hcm).unwrap();
}

#[test]
fn inline_route_config() {
    let mut hcm = hcm_rds("unused");
    hcm.route_specifier = Some(
        hcm_pb::http_connection_manager::RouteSpecifier::RouteConfig(
            route_pb::RouteConfiguration {
                name: "inline".into(),
                virtual_hosts: vec![route_pb::VirtualHost {
                    name: "vh".into(),
                    domains: vec!["*".into()],
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    );
    let l = check(hcm).unwrap();
    match &l.http_connection_manager.route_config {
        RouteSource::Inline(rc) => {
            assert_eq!(rc.name, "inline");
            assert_eq!(rc.virtual_hosts.len(), 1);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn optional_unknown_filters_are_skipped() {
    let mut hcm = hcm_rds("r");
    hcm.http_filters.insert(
        0,
        hcm_pb::HttpFilter {
            name: "unknown".into(),
            is_optional: true,
            config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
                "some.Unknown",
                &core_pb::Locality::default(),
            ))),
            ..Default::default()
        },
    );
    let l = check(hcm).unwrap();
    assert_eq!(l.http_connection_manager.http_filters.len(), 1);
}

#[test]
fn router_in_a_typed_struct() {
    let mut hcm = hcm_rds("r");
    hcm.http_filters = vec![hcm_pb::HttpFilter {
        name: "router".into(),
        config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            "xds.type.v3.TypedStruct",
            &crate::pb::xds::r#type::v3::TypedStruct {
                type_url: format!("type.googleapis.com/{ROUTER_TYPE}"),
                value: None,
            },
        ))),
        ..Default::default()
    }];
    check(hcm).unwrap();
}

#[test]
fn invalid_listeners() {
    // Not an API listener.
    let bytes = prost::Message::encode_to_vec(&listener_pb::Listener {
        name: "l".into(),
        ..Default::default()
    });
    let (_, r) = decode(&bytes, &DecodeContext::default()).unwrap();
    assert!(r.unwrap_err().message().contains("no api_listener"));

    // The api_listener is not an HCM.
    let bytes = prost::Message::encode_to_vec(&listener_pb::Listener {
        name: "l".into(),
        api_listener: Some(listener_pb::ApiListener {
            api_listener: Some(any("some.Other", &core_pb::Locality::default())),
        }),
        ..Default::default()
    });
    let (_, r) = decode(&bytes, &DecodeContext::default()).unwrap();
    assert!(r.unwrap_err().message().contains("unsupported type"));

    // Garbage bytes: not even a name.
    assert!(decode(&[0xff, 0xff], &DecodeContext::default()).is_err());

    let mut hcm = hcm_rds("r");
    hcm.route_specifier = None;
    check_err(hcm, "no route_specifier");

    let mut hcm = hcm_rds("r");
    hcm.route_specifier =
        Some(hcm_pb::http_connection_manager::RouteSpecifier::ScopedRoutes(Default::default()));
    check_err(hcm, "scoped_routes");

    let mut hcm = hcm_rds("r");
    if let Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(rds)) =
        &mut hcm.route_specifier
    {
        rds.config_source = None;
    }
    check_err(hcm, "ConfigSource is missing");

    let mut hcm = hcm_rds("r");
    if let Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(rds)) =
        &mut hcm.route_specifier
    {
        rds.config_source = Some(core_pb::ConfigSource {
            config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Path(
                "/x".into(),
            )),
            ..Default::default()
        });
    }
    check_err(hcm, "neither ads nor self");

    let mut hcm = hcm_rds("r");
    hcm.common_http_protocol_options = Some(core_pb::HttpProtocolOptions {
        max_stream_duration: Some(dur(-1, 0)),
        ..Default::default()
    });
    check_err(hcm, "max_stream_duration");

    let mut hcm = hcm_rds("r");
    hcm.http_filters.clear();
    check_err(hcm, "must be the router");

    let mut hcm = hcm_rds("r");
    let mut dup = router();
    dup.name = "dup".into();
    dup.is_optional = true;
    dup.config_type = Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
        "some.Unknown",
        &core_pb::Locality::default(),
    )));
    hcm.http_filters.insert(0, dup.clone());
    hcm.http_filters.insert(0, dup);
    check_err(hcm, "duplicate filter name");

    let mut hcm = hcm_rds("r");
    let mut second = router();
    second.name = "router2".into();
    hcm.http_filters.push(second);
    check_err(hcm, "terminal filter is not last");

    let mut hcm = hcm_rds("r");
    hcm.http_filters.insert(
        0,
        hcm_pb::HttpFilter {
            name: "fault".into(),
            config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
                "envoy.extensions.filters.http.rbac.v3.RBAC",
                &core_pb::Locality::default(),
            ))),
            ..Default::default()
        },
    );
    check_err(hcm, "unsupported filter type");

    let mut hcm = hcm_rds("r");
    hcm.http_filters[0].config_type = None;
    check_err(hcm, "no typed_config");

    let mut hcm = hcm_rds("r");
    hcm.http_filters[0].name.clear();
    check_err(hcm, "empty filter name");
}
