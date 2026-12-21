use std::collections::BTreeMap;
use std::rc::Rc;

use super::*;
use crate::resource::testutil::any;

fn ctx(trusted: bool) -> DecodeContext {
    let mut allowed = BTreeMap::new();
    allowed.insert(
        "dns:///allowed.example:443".to_owned(),
        AllowedService {
            channel_creds: ChannelCreds::Insecure,
            call_creds: vec![CallCreds::JwtTokenFile {
                path: "/jwt".into(),
            }],
        },
    );
    DecodeContext {
        certificate_providers: ["roots".to_owned(), "id".to_owned()].into(),
        trusted_xds_server: trusted,
        allowed_grpc_services: Rc::new(allowed),
        ..DecodeContext::default()
    }
}

fn header_value(key: &str, value: &str, raw: &[u8]) -> core_pb::HeaderValue {
    core_pb::HeaderValue {
        key: key.into(),
        value: value.into(),
        raw_value: raw.to_vec(),
    }
}

fn instance(name: &str) -> tls_pb::common_tls_context::CertificateProviderInstance {
    tls_pb::common_tls_context::CertificateProviderInstance {
        instance_name: name.into(),
        certificate_name: "c".into(),
    }
}

fn service(
    target: &str,
    channel: Vec<prost_types::Any>,
    call: Vec<prost_types::Any>,
) -> core_pb::GrpcService {
    core_pb::GrpcService {
        target_specifier: Some(core_pb::grpc_service::TargetSpecifier::GoogleGrpc(
            core_pb::grpc_service::GoogleGrpc {
                target_uri: target.into(),
                channel_credentials_plugin: channel,
                call_credentials_plugin: call,
                ..Default::default()
            },
        )),
        timeout: Some(prost_types::Duration {
            seconds: 2,
            nanos: 0,
        }),
        initial_metadata: vec![header_value("x-a", "1", b"")],
        ..Default::default()
    }
}

fn insecure() -> prost_types::Any {
    any(INSECURE, &crate::pb::envoy::extensions::grpc_service::channel_credentials::insecure::v3::InsecureCredentials {})
}

fn token(t: &str) -> prost_types::Any {
    any(
        ACCESS_TOKEN,
        &access_token_pb::AccessTokenCredentials { token: t.into() },
    )
}

fn err(g: &core_pb::GrpcService, trusted: bool) -> String {
    parse(g, &ctx(trusted)).unwrap_err().to_string()
}

#[test]
fn from_a_trusted_server_everything_comes_from_the_resource() {
    let unknown = any("some.Unknown", &prost_types::Duration::default());
    let g = service(
        "dns:///side.example:443",
        vec![unknown.clone(), insecure()],
        vec![unknown, token("t")],
    );
    let s = parse(&g, &ctx(true)).unwrap();
    assert_eq!(s.target_uri, "dns:///side.example:443");
    assert_eq!(s.channel_creds, SideChannelCreds::Insecure);
    assert_eq!(s.call_creds, [SideCallCreds::AccessToken("t".into())]);
    assert_eq!(s.timeout, Some(Duration::from_secs(2)));
    assert_eq!(s.initial_metadata, [("x-a".to_owned(), b"1".to_vec())]);

    // Each channel credentials type.
    let google = any(
        GOOGLE_DEFAULT,
        &crate::pb::envoy::extensions::grpc_service::channel_credentials::google_default::v3::GoogleDefaultCredentials {},
    );
    let tls = |roots: Option<&str>, id: Option<&str>| {
        any(
            TLS,
            &tls_creds_pb::TlsCredentials {
                root_certificate_provider: roots.map(instance),
                identity_certificate_provider: id.map(instance),
            },
        )
    };
    let xds = |fallback: Option<prost_types::Any>| {
        any(
            XDS,
            &xds_creds_pb::XdsCredentials {
                fallback_credentials: fallback,
            },
        )
    };
    let channel = |c: prost_types::Any| {
        parse(&service("dns:///s:1", vec![c], vec![]), &ctx(true)).map(|s| s.channel_creds)
    };
    assert_eq!(
        channel(google.clone()).unwrap(),
        SideChannelCreds::GoogleDefault
    );
    assert_eq!(
        channel(tls(Some("roots"), Some("id"))).unwrap(),
        SideChannelCreds::Tls {
            roots: CertificateProviderInstance {
                instance_name: "roots".into(),
                certificate_name: "c".into()
            },
            identity: Some(CertificateProviderInstance {
                instance_name: "id".into(),
                certificate_name: "c".into()
            }),
        }
    );
    assert_eq!(
        channel(xds(Some(google))).unwrap(),
        SideChannelCreds::Xds {
            fallback: Box::new(SideChannelCreds::GoogleDefault)
        }
    );
    // Bad configs of supported types.
    for (c, want) in [
        (tls(None, None), "root_certificate_provider: field not set"),
        (tls(Some("nope"), None), "not in the bootstrap"),
        (
            tls(Some("roots"), Some("nope")),
            "identity_certificate_provider",
        ),
        (xds(None), "fallback_credentials: field not set"),
        (
            xds(Some(tls(None, None))),
            "fallback_credentials: root_certificate_provider: field not set",
        ),
        (
            xds(Some(any("some.Unknown", &prost_types::Duration::default()))),
            "unsupported channel credentials type",
        ),
        (
            prost_types::Any {
                type_url: format!("type.googleapis.com/{TLS}"),
                value: vec![0xff],
            },
            "cannot decode TlsCredentials",
        ),
        (
            any(
                "xds.type.v3.TypedStruct",
                &crate::pb::xds::r#type::v3::TypedStruct {
                    type_url: format!("type.googleapis.com/{INSECURE}"),
                    value: None,
                },
            ),
            "can't decode config",
        ),
    ] {
        let e = channel(c).unwrap_err().to_string();
        assert!(e.contains(want), "{e} / {want}");
    }
    // Some channel credentials are required, and one must be supported.
    assert!(err(&service("dns:///s:1", vec![], vec![]), true).contains("field not set"));
    let unknown = any("some.Unknown", &prost_types::Duration::default());
    assert!(
        err(&service("dns:///s:1", vec![unknown], vec![]), true)
            .contains("no supported channel credentials type found")
    );
    // Call credentials, bad.
    assert!(
        err(
            &service("dns:///s:1", vec![insecure()], vec![token("")]),
            true
        )
        .contains("token: field not set")
    );
    let typed = any(
        "xds.type.v3.TypedStruct",
        &crate::pb::xds::r#type::v3::TypedStruct {
            type_url: format!("type.googleapis.com/{ACCESS_TOKEN}"),
            value: None,
        },
    );
    assert!(
        err(&service("dns:///s:1", vec![insecure()], vec![typed]), true)
            .contains("can't decode config")
    );
}

#[test]
fn from_an_untrusted_server_the_bootstrap_decides() {
    let g = service("dns:///allowed.example:443", vec![], vec![token("ignored")]);
    let s = parse(&g, &ctx(false)).unwrap();
    assert_eq!(
        s.channel_creds,
        SideChannelCreds::Bootstrap(ChannelCreds::Insecure)
    );
    assert_eq!(
        s.call_creds,
        [SideCallCreds::Bootstrap(CallCreds::JwtTokenFile {
            path: "/jwt".into()
        })]
    );
    // Initial metadata is ignored.
    assert!(s.initial_metadata.is_empty());
    assert!(
        err(&service("dns:///other.example:443", vec![], vec![]), false)
            .contains("not present in \"allowed_grpc_services\"")
    );
}

#[test]
fn target_and_timeout_are_checked() {
    let mut g = service("", vec![insecure()], vec![]);
    assert!(err(&g, true).contains("invalid target URI"));
    for ok in [
        "xds:///svc",
        "localhost:50051",
        "unix:/tmp/s",
        "ipv4:10.0.0.1:443",
    ] {
        g = service(ok, vec![insecure()], vec![]);
        assert!(parse(&g, &ctx(true)).is_ok(), "{ok}");
    }
    g = service("ipv4:not-an-ip", vec![insecure()], vec![]);
    assert!(err(&g, true).contains("invalid target URI"));
    g = service("dns:///s:1", vec![insecure()], vec![]);
    g.timeout = Some(prost_types::Duration::default());
    assert!(err(&g, true).contains("timeout: duration must be positive"));
    g.timeout = Some(prost_types::Duration {
        seconds: -1,
        nanos: 0,
    });
    assert!(err(&g, true).contains("timeout"));
    g.timeout = None;
    assert_eq!(parse(&g, &ctx(true)).unwrap().timeout, None);
    g.target_specifier = None;
    assert!(err(&g, true).contains("google_grpc: field not set"));
    g.target_specifier = Some(core_pb::grpc_service::TargetSpecifier::EnvoyGrpc(
        Default::default(),
    ));
    assert!(err(&g, true).contains("google_grpc: field not set"));
}

#[test]
fn header_values_follow_a102() {
    let ok = |k: &str, v: &str, raw: &[u8]| header(&header_value(k, v, raw)).unwrap();
    let bad =
        |k: &str, v: &str, raw: &[u8]| header(&header_value(k, v, raw)).unwrap_err().to_string();
    // raw_value first, then value.
    assert_eq!(ok("x-a", "v", b"raw"), ("x-a".to_owned(), b"raw".to_vec()));
    assert_eq!(ok("x-a", "v", b""), ("x-a".to_owned(), b"v".to_vec()));
    // -bin values are base64, padded or not.
    assert_eq!(ok("x-bin", "", b"AAE="), ("x-bin".to_owned(), vec![0, 1]));
    assert_eq!(ok("x-bin", "AAE", b""), ("x-bin".to_owned(), vec![0, 1]));
    assert!(bad("x-bin", "", b"!!").contains("raw_value: invalid base64"));
    for key in [":path", "grpc-timeout", "host"] {
        assert!(bad(key, "v", b"").contains("not allowed"), "{key}");
    }
    for key in ["", "X-Upper", "a b"] {
        assert!(bad(key, "v", b"").contains("illegal header key"), "{key:?}");
    }
    assert!(bad(&"k".repeat(MAX_HEADER_NAME + 1), "v", b"").contains("longer than 16384"));
    assert!(bad("x-a", "", b"").contains("either value or raw_value must be set"));
    assert!(bad("x-a", "", b"\n").contains("raw_value: illegal header value"));
    assert!(bad("x-a", "\x01", b"").contains("value: illegal header value"));
    assert!(bad("x-a", &"v".repeat(MAX_HEADER_VALUE + 1), b"").contains("longer than 32768"));
    // In a GrpcService, as initial metadata.
    let mut g = service("dns:///s:1", vec![insecure()], vec![]);
    g.initial_metadata = vec![header_value("host", "h", b"")];
    assert!(err(&g, true).contains("initial_metadata[0]"));
}
