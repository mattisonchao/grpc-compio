use super::*;
use crate::resource::testutil::any;

fn socket(address: &str, port: Option<core_pb::socket_address::PortSpecifier>) -> core_pb::Address {
    core_pb::Address {
        address: Some(core_pb::address::Address::SocketAddress(
            core_pb::SocketAddress {
                address: address.into(),
                port_specifier: port,
                ..Default::default()
            },
        )),
    }
}

fn port(p: u32) -> Option<core_pb::socket_address::PortSpecifier> {
    Some(core_pb::socket_address::PortSpecifier::PortValue(p))
}

fn json_struct(key: &str, value: &str) -> prost_types::Struct {
    prost_types::Struct {
        fields: [(
            key.to_owned(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(value.into())),
            },
        )]
        .into(),
    }
}

#[test]
fn typed_values_win_over_json_ones() {
    let metadata = core_pb::Metadata {
        typed_filter_metadata: [
            (
                "proxy".to_owned(),
                any(ADDRESS_TYPE, &socket("10.0.0.1", port(3128))),
            ),
            ("v6".to_owned(), any(ADDRESS_TYPE, &socket("::1", port(80)))),
            // Not a registered type: ignored, so the JSON value is used.
            (
                "other".to_owned(),
                any("google.protobuf.Struct", &json_struct("a", "b")),
            ),
        ]
        .into(),
        filter_metadata: [
            ("proxy".to_owned(), json_struct("ignored", "yes")),
            ("other".to_owned(), json_struct("k", "v")),
        ]
        .into(),
    };
    let parsed = parse(Some(&metadata), &Experiments::all()).unwrap();
    assert_eq!(
        parsed,
        Metadata::from([
            (
                "proxy".to_owned(),
                MetadataValue::Address("10.0.0.1:3128".parse().unwrap())
            ),
            (
                "v6".to_owned(),
                MetadataValue::Address("[::1]:80".parse().unwrap())
            ),
            (
                "other".to_owned(),
                MetadataValue::Json(serde_json::json!({"k": "v"}))
            ),
        ])
    );
    assert!(parse(None, &Experiments::all()).unwrap().is_empty());
}

#[test]
fn invalid_addresses_are_refused() {
    let refused = |value: prost_types::Any| {
        let metadata = core_pb::Metadata {
            typed_filter_metadata: [("k".to_owned(), value)].into(),
            ..Default::default()
        };
        parse(Some(&metadata), &Experiments::all())
            .unwrap_err()
            .to_string()
    };
    let named = Some(core_pb::socket_address::PortSpecifier::NamedPort(
        "http".into(),
    ));
    for (address, message) in [
        (core_pb::Address::default(), "socket_address is not set"),
        (
            socket("proxy.internal", port(1)),
            "\"proxy.internal\" is not an IP address",
        ),
        (socket("10.0.0.1", None), "port_value is not set"),
        (socket("10.0.0.1", named), "port_value is not set"),
        (
            socket("10.0.0.1", port(70_000)),
            "port 70000 is out of range",
        ),
    ] {
        let error = refused(any(ADDRESS_TYPE, &address));
        assert!(error.contains(message), "{error}");
        assert!(error.contains("typed_filter_metadata[\"k\"]"), "{error}");
    }
    let garbage = prost_types::Any {
        type_url: format!("type.googleapis.com/{ADDRESS_TYPE}"),
        value: vec![0xff],
    };
    assert!(refused(garbage).contains("cannot decode Address"));
}

/// Without GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT, `Address` isn't a registered
/// type: it is ignored, and the `filter_metadata` value of the key is used.
#[test]
fn addresses_need_http_connect() {
    let metadata = core_pb::Metadata {
        typed_filter_metadata: [(
            "proxy".to_owned(),
            any(ADDRESS_TYPE, &core_pb::Address::default()),
        )]
        .into(),
        filter_metadata: [("proxy".to_owned(), json_struct("k", "v"))].into(),
    };
    assert_eq!(
        parse(Some(&metadata), &Experiments::default()).unwrap(),
        Metadata::from([(
            "proxy".to_owned(),
            MetadataValue::Json(serde_json::json!({"k": "v"}))
        )])
    );
}

/// gRFC A83: an Audience is its url, which must not be empty.
#[test]
fn audiences() {
    let audience = |url: &str| {
        any(
            AUDIENCE_TYPE,
            &gcp_authn_pb::Audience {
                url: url.into(),
                ..Default::default()
            },
        )
    };
    let metadata = |value| core_pb::Metadata {
        typed_filter_metadata: [("gcp_authn".to_owned(), value)].into(),
        ..Default::default()
    };
    assert_eq!(
        parse(
            Some(&metadata(audience("https://svc.example.com"))),
            &Experiments::all()
        )
        .unwrap(),
        Metadata::from([(
            "gcp_authn".to_owned(),
            MetadataValue::Audience("https://svc.example.com".into())
        )])
    );
    let error = parse(Some(&metadata(audience(""))), &Experiments::all())
        .unwrap_err()
        .to_string();
    assert!(error.contains("Audience: url is empty"), "{error}");
}
