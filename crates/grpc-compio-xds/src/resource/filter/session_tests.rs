use super::*;
use crate::pb::envoy::config::core::v3::TypedExtensionConfig;
use crate::pb::envoy::extensions::filters::http::stateful_session::v3 as ss_pb;
use crate::pb::envoy::extensions::http::stateful_session::cookie::v3 as cookie_pb;
use crate::resource::testutil::{any, dur};

fn with_cookie(name: &str) -> ss_pb::StatefulSession {
    ss_pb::StatefulSession {
        session_state: Some(TypedExtensionConfig {
            name: "cookie".into(),
            typed_config: Some(any(
                COOKIE_STATE_TYPE,
                &cookie_pb::CookieBasedSessionState {
                    cookie: Some(crate::pb::envoy::r#type::http::v3::Cookie {
                        name: name.into(),
                        ttl: Some(dur(60, 0)),
                        path: "/".into(),
                        attributes: vec![],
                    }),
                },
            )),
        }),
        ..Default::default()
    }
}

fn enc<M: prost::Message>(m: &M) -> Vec<u8> {
    m.encode_to_vec()
}

#[test]
fn session_filter() {
    let c = session(Some(&enc(&with_cookie("grpc-session"))))
        .unwrap()
        .unwrap();
    assert_eq!(c.name, "grpc-session");
    assert_eq!(c.path, "/");
    assert_eq!(c.ttl, Some(Duration::from_secs(60)));
    assert_eq!(
        top_level(
            SESSION_TYPE,
            Some(&enc(&with_cookie("x"))),
            &Default::default()
        )
        .unwrap()
        .map(|c| matches!(c, HttpFilterConfig::StatefulSession(Some(_)))),
        Some(true)
    );
    // No session state: the filter does nothing.
    assert_eq!(
        session(Some(&enc(&ss_pb::StatefulSession::default()))).unwrap(),
        None
    );
    assert!(
        session(Some(&enc(&with_cookie(""))))
            .unwrap_err()
            .message()
            .contains("no name")
    );
}

#[test]
fn session_overrides() {
    let mut m = std::collections::HashMap::new();
    m.insert(
        "off".to_owned(),
        any(
            SESSION_ROUTE_TYPE,
            &ss_pb::StatefulSessionPerRoute {
                r#override: Some(ss_pb::stateful_session_per_route::Override::Disabled(true)),
            },
        ),
    );
    m.insert(
        "other".to_owned(),
        any(
            SESSION_ROUTE_TYPE,
            &ss_pb::StatefulSessionPerRoute {
                r#override: Some(
                    ss_pb::stateful_session_per_route::Override::StatefulSession(with_cookie(
                        "route-cookie",
                    )),
                ),
            },
        ),
    );
    let o = overrides(&m, &Default::default()).unwrap();
    assert_eq!(o["off"], FilterOverride::Disabled);
    match &o["other"] {
        FilterOverride::Config(HttpFilterConfig::StatefulSession(Some(c))) => {
            assert_eq!(c.name, "route-cookie")
        }
        other => panic!("{other:?}"),
    }
}
