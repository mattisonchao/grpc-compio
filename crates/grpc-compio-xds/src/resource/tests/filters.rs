use std::collections::HashMap;

use prost::Message;

use super::super::filter::*;
use super::super::testutil::{any, dur, expect_errors};
use crate::pb::envoy::config::core::v3::TypedExtensionConfig;
use crate::pb::envoy::config::route::v3::FilterConfig;
use crate::pb::envoy::extensions::filters::http::fault::v3 as fault_pb;
use crate::pb::envoy::extensions::filters::http::stateful_session::v3 as ss_pb;
use crate::pb::envoy::extensions::http::stateful_session::cookie::v3 as cookie_pb;
use crate::pb::envoy::r#type::v3::FractionalPercent;

const SESSION_ROUTE: &str =
    "envoy.extensions.filters.http.stateful_session.v3.StatefulSessionPerRoute";
const COOKIE_STATE: &str =
    "envoy.extensions.http.stateful_session.cookie.v3.CookieBasedSessionState";

fn abort(error_type: Option<fault_pb::fault_abort::ErrorType>, denominator: i32) -> Vec<u8> {
    fault_pb::HttpFault {
        abort: Some(fault_pb::FaultAbort {
            percentage: Some(FractionalPercent {
                numerator: 3,
                denominator,
            }),
            error_type,
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec()
}

fn session(state: Option<prost_types::Any>) -> ss_pb::StatefulSession {
    ss_pb::StatefulSession {
        session_state: Some(TypedExtensionConfig {
            name: "state".into(),
            typed_config: state,
        }),
        ..Default::default()
    }
}

fn cookie_state(
    cookie: Option<crate::pb::envoy::r#type::http::v3::Cookie>,
) -> ss_pb::StatefulSession {
    session(Some(any(
        COOKIE_STATE,
        &cookie_pb::CookieBasedSessionState { cookie },
    )))
}

fn top(s: &ss_pb::StatefulSession) -> super::super::VResult<Option<HttpFilterConfig>> {
    top_level(SESSION_TYPE, Some(&s.encode_to_vec()), &Default::default())
}

fn one_override(any: prost_types::Any) -> super::super::VResult<FilterOverrides> {
    overrides(&HashMap::from([("f".to_owned(), any)]), &Default::default())
}

fn typed_struct(type_name: &str) -> prost_types::Any {
    any(
        "xds.type.v3.TypedStruct",
        &crate::pb::xds::r#type::v3::TypedStruct {
            type_url: format!("type.googleapis.com/{type_name}"),
            value: None,
        },
    )
}

/// A fault percentage over ten thousand keeps that denominator.
#[test]
fn fault_percentage_per_ten_thousand() {
    let grpc = Some(fault_pb::fault_abort::ErrorType::GrpcStatus(14));
    let Some(HttpFilterConfig::Fault(f)) =
        top_level(FAULT_TYPE, Some(&abort(grpc, 1)), &Default::default()).unwrap()
    else {
        panic!("not a fault filter");
    };
    assert_eq!(
        f.abort.unwrap().percentage,
        grpc_compio_fault::FractionalPercent::new(3, grpc_compio_fault::Denominator::TenThousand)
    );
}

/// Each broken filter config is rejected with an error naming what is
/// wrong.
#[test]
fn rejects_invalid_filter_configs() {
    let grpc = Some(fault_pb::fault_abort::ErrorType::GrpcStatus(14));
    let bad_ttl = crate::pb::envoy::r#type::http::v3::Cookie {
        name: "c".into(),
        ttl: Some(dur(-1, 0)),
        ..Default::default()
    };
    expect_errors(vec![
        (
            "unknown denominator",
            top_level(FAULT_TYPE, Some(&abort(grpc, 9)), &Default::default()),
            "abort.percentage: unknown denominator 9",
        ),
        (
            "abort without error type",
            top_level(FAULT_TYPE, Some(&abort(None, 0)), &Default::default()),
            "abort has no error_type",
        ),
        (
            "session state without config",
            top(&session(None)),
            "session_state has no typed_config",
        ),
        (
            "unsupported session state",
            top(&session(Some(any("other.State", &FilterConfig::default())))),
            "unsupported session state \"other.State\"",
        ),
        (
            "cookie state without cookie",
            top(&cookie_state(None)),
            "CookieBasedSessionState has no cookie",
        ),
        (
            "negative cookie ttl",
            top(&cookie_state(Some(bad_ttl))),
            "cookie.ttl: negative duration",
        ),
        (
            "session filter in a TypedStruct",
            top_level(SESSION_TYPE, None, &Default::default()),
            "StatefulSession in a TypedStruct is not supported",
        ),
    ]);
}

/// Each broken per-route override is rejected with an error naming the
/// filter and what is wrong.
#[test]
fn rejects_invalid_overrides() {
    expect_errors(vec![
        (
            "session override in a TypedStruct",
            one_override(typed_struct(SESSION_ROUTE)),
            "StatefulSessionPerRoute in a TypedStruct is not supported",
        ),
        (
            "session override without override",
            one_override(any(
                SESSION_ROUTE,
                &ss_pb::StatefulSessionPerRoute::default(),
            )),
            "StatefulSessionPerRoute has no override",
        ),
        (
            "session override disabled: false",
            one_override(any(
                SESSION_ROUTE,
                &ss_pb::StatefulSessionPerRoute {
                    r#override: Some(ss_pb::stateful_session_per_route::Override::Disabled(false)),
                },
            )),
            "StatefulSessionPerRoute has no override",
        ),
        (
            "required FilterConfig without config",
            one_override(any(
                "envoy.config.route.v3.FilterConfig",
                &FilterConfig::default(),
            )),
            "typed_per_filter_config \"f\": FilterConfig has no config",
        ),
        (
            "RBAC override in a TypedStruct",
            one_override(typed_struct(crate::server::rbac::RBAC_PER_ROUTE_TYPE)),
            "RBACPerRoute in a TypedStruct is not supported",
        ),
    ]);
}
