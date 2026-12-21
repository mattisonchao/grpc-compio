use super::*;

/// The filter as a client with every experiment guard on parses it.
fn validate_filter(bytes: &[u8], name: &str) -> VResult<RbacConfig> {
    super::validate_filter(bytes, name, &Experiments::all())
}

fn validate_per_route(bytes: &[u8], name: &str) -> VResult<RbacConfig> {
    super::validate_per_route(bytes, name, &Experiments::all())
}

use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use grpc_compio::server::IncomingCall;

fn exact(s: &str) -> matcher_pb::StringMatcher {
    matcher_pb::StringMatcher {
        match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(s.into())),
        ignore_case: false,
    }
}

fn path_perm(path: &str) -> rbac_pb::Permission {
    rbac_pb::Permission {
        rule: Some(rbac_pb::permission::Rule::UrlPath(
            matcher_pb::PathMatcher {
                rule: Some(matcher_pb::path_matcher::Rule::Path(exact(path))),
            },
        )),
    }
}

fn any_principal() -> rbac_pb::Principal {
    rbac_pb::Principal {
        identifier: Some(rbac_pb::principal::Identifier::Any(true)),
    }
}

fn header_principal(name: &str, value: &str) -> rbac_pb::Principal {
    rbac_pb::Principal {
        identifier: Some(rbac_pb::principal::Identifier::Header(
            route_pb::HeaderMatcher {
                name: name.into(),
                header_match_specifier: Some(
                    route_pb::header_matcher::HeaderMatchSpecifier::ExactMatch(value.into()),
                ),
                ..Default::default()
            },
        )),
    }
}

fn policy(perms: Vec<rbac_pb::Permission>, ids: Vec<rbac_pb::Principal>) -> rbac_pb::Policy {
    rbac_pb::Policy {
        permissions: perms,
        principals: ids,
        ..Default::default()
    }
}

fn config(action: rbac_pb::rbac::Action, policies: Vec<(&str, rbac_pb::Policy)>) -> Vec<u8> {
    filter_pb::Rbac {
        rules: Some(rbac_pb::Rbac {
            action: action as i32,
            policies: policies
                .into_iter()
                .map(|(n, p)| (n.to_owned(), p))
                .collect(),
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec()
}

fn allowed(config: &RbacConfig, path: &str, headers: &[(&str, &str)]) -> bool {
    let mut request = http::Request::builder().uri(format!("http://svc{path}"));
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    let (head, ()) = request.body(()).unwrap().into_parts();
    match &config.policy {
        None => true,
        Some(policy) => policy.check(&IncomingCall::new(&head)).is_ok(),
    }
}

#[test]
fn allow_takes_only_what_a_policy_matches() {
    let bytes = config(
        rbac_pb::rbac::Action::Allow,
        vec![
            (
                "get",
                policy(vec![path_perm("/a.S/Get")], vec![any_principal()]),
            ),
            (
                "admin",
                policy(
                    vec![rbac_pb::Permission {
                        rule: Some(rbac_pb::permission::Rule::Any(true)),
                    }],
                    vec![header_principal("x-user", "admin")],
                ),
            ),
        ],
    );
    let c = validate_filter(&bytes, "rbac").unwrap();
    assert!(allowed(&c, "/a.S/Get", &[]));
    assert!(!allowed(&c, "/a.S/Put", &[]));
    assert!(allowed(&c, "/a.S/Put", &[("x-user", "admin")]));
}

#[test]
fn deny_refuses_what_a_policy_matches_and_takes_the_rest() {
    let bytes = config(
        rbac_pb::rbac::Action::Deny,
        vec![(
            "no-put",
            policy(vec![path_perm("/a.S/Put")], vec![any_principal()]),
        )],
    );
    let c = validate_filter(&bytes, "rbac").unwrap();
    assert!(allowed(&c, "/a.S/Get", &[]));
    assert!(!allowed(&c, "/a.S/Put", &[]));
}

#[test]
fn log_and_missing_rules_allow_everything() {
    let bytes = config(
        rbac_pb::rbac::Action::Log,
        vec![(
            "p",
            policy(vec![path_perm("/a.S/Put")], vec![any_principal()]),
        )],
    );
    assert!(validate_filter(&bytes, "rbac").unwrap().policy.is_none());
    let empty = filter_pb::Rbac::default().encode_to_vec();
    assert!(validate_filter(&empty, "rbac").unwrap().policy.is_none());
    let per_route = filter_pb::RbacPerRoute::default().encode_to_vec();
    assert!(
        validate_per_route(&per_route, "rbac")
            .unwrap()
            .policy
            .is_none()
    );
}

#[test]
fn an_allow_config_with_no_policies_denies_everything() {
    let bytes = config(rbac_pb::rbac::Action::Allow, vec![]);
    let c = validate_filter(&bytes, "rbac").unwrap();
    assert!(!allowed(&c, "/a.S/Get", &[]));
}

#[test]
fn invalid_configs() {
    let mut p = policy(vec![path_perm("/x")], vec![any_principal()]);
    p.condition = Some(Default::default());
    assert!(validate_filter(&config(rbac_pb::rbac::Action::Allow, vec![("p", p)]), "r").is_err());
    let scheme = policy(
        vec![path_perm("/x")],
        vec![header_principal(":scheme", "http")],
    );
    let err = validate_filter(
        &config(rbac_pb::rbac::Action::Allow, vec![("p", scheme)]),
        "r",
    )
    .unwrap_err();
    assert!(err.message().contains(":scheme"), "{err}");
    let grpc = policy(
        vec![path_perm("/x")],
        vec![header_principal("grpc-foo", "1")],
    );
    assert!(
        validate_filter(
            &config(rbac_pb::rbac::Action::Allow, vec![("p", grpc)]),
            "r"
        )
        .is_err()
    );
    let no_principals = policy(vec![path_perm("/x")], vec![]);
    assert!(
        validate_filter(
            &config(rbac_pb::rbac::Action::Allow, vec![("p", no_principals)]),
            "r"
        )
        .is_err()
    );
    assert!(validate_filter(b"\xff\xff", "r").is_err());
}

#[test]
fn metadata_never_matches_and_server_names_are_empty() {
    let metadata = rbac_pb::Permission {
        rule: Some(rbac_pb::permission::Rule::Metadata(Default::default())),
    };
    let sni = |name: &str| rbac_pb::Permission {
        rule: Some(rbac_pb::permission::Rule::RequestedServerName(exact(name))),
    };
    let c = |perm| {
        validate_filter(
            &config(
                rbac_pb::rbac::Action::Allow,
                vec![("p", policy(vec![perm], vec![any_principal()]))],
            ),
            "r",
        )
        .unwrap()
    };
    assert!(!allowed(&c(metadata), "/a.S/M", &[]));
    assert!(allowed(&c(sni("")), "/a.S/M", &[]));
    assert!(!allowed(&c(sni("a.example")), "/a.S/M", &[]));
}

fn header_matcher(
    name: &str,
    spec: route_pb::header_matcher::HeaderMatchSpecifier,
    invert: bool,
) -> rbac_pb::Principal {
    rbac_pb::Principal {
        identifier: Some(rbac_pb::principal::Identifier::Header(
            route_pb::HeaderMatcher {
                name: name.into(),
                header_match_specifier: Some(spec),
                invert_match: invert,
                ..Default::default()
            },
        )),
    }
}

fn any_permission() -> rbac_pb::Permission {
    rbac_pb::Permission {
        rule: Some(rbac_pb::permission::Rule::Any(true)),
    }
}

fn by_header(action: rbac_pb::rbac::Action, principal: rbac_pb::Principal) -> RbacConfig {
    validate_filter(
        &config(
            action,
            vec![("p", policy(vec![any_permission()], vec![principal]))],
        ),
        "r",
    )
    .unwrap()
}

/// A header the request doesn't have matches no value test, inverted or
/// not; only presence tests see it absent (gRFC A41).
#[test]
fn a_header_the_request_lacks() {
    use route_pb::header_matcher::HeaderMatchSpecifier as S;
    let allow = |spec, invert| {
        by_header(
            rbac_pb::rbac::Action::Allow,
            header_matcher("x-unknown", spec, invert),
        )
    };
    let deny = |spec, invert| {
        by_header(
            rbac_pb::rbac::Action::Deny,
            header_matcher("x-unknown", spec, invert),
        )
    };
    let exact = || S::ExactMatch("v".into());
    assert!(!allowed(&allow(exact(), false), "/a.S/M", &[]));
    assert!(!allowed(&allow(exact(), true), "/a.S/M", &[]));
    assert!(allowed(&deny(exact(), false), "/a.S/M", &[]));
    assert!(allowed(&deny(exact(), true), "/a.S/M", &[]));
    // Presence: absent matches present_match == invert_match.
    assert!(!allowed(
        &allow(S::PresentMatch(true), false),
        "/a.S/M",
        &[]
    ));
    assert!(allowed(&allow(S::PresentMatch(true), true), "/a.S/M", &[]));
    assert!(allowed(
        &allow(S::PresentMatch(false), false),
        "/a.S/M",
        &[]
    ));
    assert!(allowed(
        &allow(exact(), false),
        "/a.S/M",
        &[("x-unknown", "v")]
    ));
}

/// `te` is the transport's: RBAC never sees it (gRFC A41).
#[test]
fn te_is_never_seen() {
    use route_pb::header_matcher::HeaderMatchSpecifier as S;
    let c = by_header(
        rbac_pb::rbac::Action::Deny,
        header_matcher("te", S::PresentMatch(true), false),
    );
    assert!(allowed(&c, "/a.S/M", &[("te", "trailers")]));
}

/// `:authority` and `host` are one header to RBAC.
#[test]
fn authority_and_host_are_the_same() {
    use route_pb::header_matcher::HeaderMatchSpecifier as S;
    for name in [":authority", "host"] {
        let c = by_header(
            rbac_pb::rbac::Action::Allow,
            header_matcher(name, S::ExactMatch("svc".into()), false),
        );
        assert!(allowed(&c, "/a.S/M", &[]), "{name}");
    }
}

#[test]
fn shadow_rules_are_ignored() {
    let mut filter = filter_pb::Rbac::decode(
        config(
            rbac_pb::rbac::Action::Allow,
            vec![("p", policy(vec![any_permission()], vec![any_principal()]))],
        )
        .as_slice(),
    )
    .unwrap();
    filter.shadow_rules = Some(rbac_rules_deny_all());
    let c = validate_filter(&filter.encode_to_vec(), "r").unwrap();
    assert!(allowed(&c, "/a.S/M", &[]));
}

fn rbac_rules_deny_all() -> rbac_pb::Rbac {
    rbac_pb::Rbac {
        action: rbac_pb::rbac::Action::Deny as i32,
        policies: [(
            "all".to_owned(),
            policy(vec![any_permission()], vec![any_principal()]),
        )]
        .into(),
        ..Default::default()
    }
}

#[test]
fn deny_with_no_policies_allows_everything() {
    let c = validate_filter(&config(rbac_pb::rbac::Action::Deny, vec![]), "r").unwrap();
    assert!(allowed(&c, "/a.S/M", &[]));
}

#[test]
fn port_ranges_must_be_ranges() {
    let range = |start, end| rbac_pb::Permission {
        rule: Some(rbac_pb::permission::Rule::DestinationPortRange(
            crate::pb::envoy::r#type::v3::Int32Range { start, end },
        )),
    };
    let check = |p| {
        validate_filter(
            &config(
                rbac_pb::rbac::Action::Allow,
                vec![("p", policy(vec![p], vec![any_principal()]))],
            ),
            "r",
        )
    };
    assert!(check(range(80, 90)).is_ok());
    assert!(check(range(90, 80)).is_err());
    assert!(check(range(-1, 80)).is_err());
    assert!(check(range(1, 70000)).is_err());
    let port = rbac_pb::Permission {
        rule: Some(rbac_pb::permission::Rule::DestinationPort(70000)),
    };
    assert!(check(port).is_err());
}

#[test]
fn unsupported_matchers_are_refused() {
    let unsupported = rbac_pb::Principal {
        identifier: Some(rbac_pb::principal::Identifier::FilterState(
            Default::default(),
        )),
    };
    let bytes = config(
        rbac_pb::rbac::Action::Allow,
        vec![("p", policy(vec![any_permission()], vec![unsupported]))],
    );
    assert!(validate_filter(&bytes, "r").is_err());
    let matcher = filter_pb::Rbac {
        matcher: Some(Default::default()),
        ..Default::default()
    };
    assert!(validate_filter(&matcher.encode_to_vec(), "r").is_err());
}

mod audit;
mod rules;
