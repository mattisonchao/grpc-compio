use super::*;
use crate::pb::envoy::r#type::v3::FractionalPercent;
use crate::resource::testutil::{any, dur};

pub(crate) fn fault_any(f: &fault_pb::HttpFault) -> prost_types::Any {
    any(FAULT_TYPE, f)
}

fn pct(n: u32) -> Option<FractionalPercent> {
    Some(FractionalPercent {
        numerator: n,
        denominator: 0,
    })
}

/// Filters nested in a composite filter, by side: a stateful session
/// and the GCP authentication filter run on clients only, and RBAC must
/// come as its own message.
#[test]
fn nested_filters_by_side() {
    let x = Experiments::all();
    let parse = |type_name: &str, bytes: Option<&[u8]>, side: Side| {
        nested("n", type_name, bytes, side, 1, &x)
    };
    assert_eq!(
        parse(SESSION_TYPE, Some(&[]), Side::Client).unwrap(),
        HttpFilterConfig::StatefulSession(None)
    );
    let rbac = crate::server::rbac::RBAC_TYPE;
    assert!(
        parse(rbac, None, Side::Server)
            .unwrap_err()
            .message()
            .contains("TypedStruct"),
    );
    #[cfg(feature = "gcp-authn")]
    {
        assert!(matches!(
            parse(GCP_AUTHN_TYPE, Some(&[]), Side::Either).unwrap(),
            HttpFilterConfig::GcpAuthn(c) if c.cache_size() == 10
        ));
        assert!(
            parse(GCP_AUTHN_TYPE, Some(&[]), Side::Server)
                .unwrap_err()
                .message()
                .contains("not supported on servers"),
        );
    }
}

/// gRFC A83: the cache size defaults to 10 and must not be 0.
#[test]
fn gcp_authn_configs() {
    use crate::pb::envoy::extensions::filters::http::gcp_authn::v3 as gcp_pb;
    let config = |size: Option<u64>| {
        let config = gcp_pb::GcpAuthnFilterConfig {
            cache_config: size.map(|value| gcp_pb::TokenCacheConfig {
                cache_size: Some(value),
            }),
            ..Default::default()
        };
        let any = any(GCP_AUTHN_TYPE, &config);
        gcp_authn(Some(&any.value))
    };
    assert_eq!(config(None).unwrap().cache_size(), 10);
    assert_eq!(config(Some(3)).unwrap().cache_size(), 3);
    let error = config(Some(0)).unwrap_err().to_string();
    assert!(error.contains("must be greater than 0"), "{error}");
    let error = gcp_authn(None).unwrap_err().to_string();
    assert!(error.contains("TypedStruct"), "{error}");
    let error = gcp_authn(Some(&[0xff])).unwrap_err().to_string();
    assert!(
        error.contains("cannot decode GcpAuthnFilterConfig"),
        "{error}"
    );
}

pub(crate) fn abort_all(code: u32) -> fault_pb::HttpFault {
    fault_pb::HttpFault {
        abort: Some(fault_pb::FaultAbort {
            percentage: pct(100),
            error_type: Some(fault_pb::fault_abort::ErrorType::GrpcStatus(code)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn faults() {
    let f = fault_pb::HttpFault {
        delay: Some(common_fault_pb::FaultDelay {
            percentage: pct(50),
            fault_delay_secifier: Some(
                common_fault_pb::fault_delay::FaultDelaySecifier::FixedDelay(dur(2, 0)),
            ),
        }),
        abort: Some(fault_pb::FaultAbort {
            percentage: None,
            error_type: Some(fault_pb::fault_abort::ErrorType::HttpStatus(503)),
            ..Default::default()
        }),
        max_active_faults: Some(3),
        ..Default::default()
    };
    let c = fault(Some(&prost::Message::encode_to_vec(&f))).unwrap();
    use grpc_compio_fault::{
        AbortSource, DelaySource, Denominator, FaultAbort, FaultDelay, FractionalPercent as Share,
    };
    assert_eq!(
        c.delay,
        Some(FaultDelay::new(
            DelaySource::Fixed(Duration::from_secs(2)),
            Share::from_percent(50),
        ))
    );
    // An HTTP status is kept; the fault crate maps it when it aborts.
    assert_eq!(
        c.abort,
        Some(FaultAbort::new(
            AbortSource::Http(503),
            Share::new(0, Denominator::Hundred),
        ))
    );
    assert_eq!(c.max_active_faults, Some(3));

    let c = fault(Some(&prost::Message::encode_to_vec(&abort_all(14)))).unwrap();
    assert_eq!(
        c.abort.unwrap().source,
        AbortSource::Grpc(Code::Unavailable)
    );

    let headers = fault_pb::HttpFault {
        delay: Some(common_fault_pb::FaultDelay {
            percentage: pct(100),
            fault_delay_secifier: Some(
                common_fault_pb::fault_delay::FaultDelaySecifier::HeaderDelay(Default::default()),
            ),
        }),
        abort: Some(fault_pb::FaultAbort {
            percentage: pct(100),
            error_type: Some(fault_pb::fault_abort::ErrorType::HeaderAbort(
                Default::default(),
            )),
            ..Default::default()
        }),
        ..Default::default()
    };
    let c = fault(Some(&prost::Message::encode_to_vec(&headers))).unwrap();
    assert_eq!(c.delay.unwrap().source, DelaySource::Header);
    assert_eq!(c.abort.unwrap().source, AbortSource::Header);

    // Denominators are kept, not rounded.
    let mut fine = abort_all(14);
    fine.abort.as_mut().unwrap().percentage = Some(FractionalPercent {
        numerator: 7,
        denominator: 2,
    });
    let c = fault(Some(&prost::Message::encode_to_vec(&fine))).unwrap();
    assert_eq!(
        c.abort.unwrap().percentage,
        Share::new(7, Denominator::Million)
    );

    assert!(fault(Some(&prost::Message::encode_to_vec(&abort_all(17)))).is_err());
    let bad_http = fault_pb::HttpFault {
        abort: Some(fault_pb::FaultAbort {
            error_type: Some(fault_pb::fault_abort::ErrorType::HttpStatus(99)),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(fault(Some(&prost::Message::encode_to_vec(&bad_http))).is_err());
    let no_delay = fault_pb::HttpFault {
        delay: Some(common_fault_pb::FaultDelay::default()),
        ..Default::default()
    };
    assert!(fault(Some(&prost::Message::encode_to_vec(&no_delay))).is_err());
    assert!(fault(None).is_err());
}

#[test]
fn http_status_mapping() {
    assert_eq!(code_of_http_status(400), Code::Internal);
    assert_eq!(code_of_http_status(401), Code::Unauthenticated);
    assert_eq!(code_of_http_status(403), Code::PermissionDenied);
    assert_eq!(code_of_http_status(404), Code::Unimplemented);
    for s in [429, 502, 503, 504] {
        assert_eq!(code_of_http_status(s), Code::Unavailable);
    }
    assert_eq!(code_of_http_status(500), Code::Unknown);
}

#[test]
fn override_maps() {
    use crate::pb::envoy::config::route::v3::FilterConfig;
    let mut m = std::collections::HashMap::new();
    m.insert("fault".to_owned(), fault_any(&abort_all(3)));
    m.insert(
        "off".to_owned(),
        any(
            FILTER_CONFIG_TYPE,
            &FilterConfig {
                config: None,
                is_optional: false,
                disabled: true,
            },
        ),
    );
    m.insert(
        "opt".to_owned(),
        any(
            FILTER_CONFIG_TYPE,
            &FilterConfig {
                config: Some(any("some.Unknown", &fault_pb::HttpFault::default())),
                is_optional: true,
                disabled: false,
            },
        ),
    );
    let o = overrides(&m, &Default::default()).unwrap();
    assert_eq!(o.len(), 2);
    assert!(matches!(
        o["fault"],
        FilterOverride::Config(HttpFilterConfig::Fault(_))
    ));
    assert_eq!(o["off"], FilterOverride::Disabled);

    let mut m = std::collections::HashMap::new();
    m.insert(
        "x".to_owned(),
        any("some.Unknown", &fault_pb::HttpFault::default()),
    );
    assert!(
        overrides(&m, &Default::default())
            .unwrap_err()
            .message()
            .contains("unsupported override")
    );
}
