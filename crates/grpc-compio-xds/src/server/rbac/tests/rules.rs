//! Permission and principal rules: sets, negation, headers, destinations, addresses, authentication, and the ones that are refused.

#[allow(clippy::wildcard_imports)]
use super::*;

/// An ALLOW config whose one policy has `perm` and any principal.
fn with_permission(perm: rbac_pb::Permission) -> VResult<RbacConfig> {
    validate_filter(
        &config(
            rbac_pb::rbac::Action::Allow,
            vec![("p", policy(vec![perm], vec![any_principal()]))],
        ),
        "r",
    )
}

/// An ALLOW config whose one policy has any permission and `id`.
fn with_principal(id: rbac_pb::Principal) -> VResult<RbacConfig> {
    validate_filter(
        &config(
            rbac_pb::rbac::Action::Allow,
            vec![("p", policy(vec![any_permission()], vec![id]))],
        ),
        "r",
    )
}

fn perm(rule: rbac_pb::permission::Rule) -> rbac_pb::Permission {
    rbac_pb::Permission { rule: Some(rule) }
}

fn id(identifier: rbac_pb::principal::Identifier) -> rbac_pb::Principal {
    rbac_pb::Principal {
        identifier: Some(identifier),
    }
}

fn cidr_pb(ip: &str, len: u32) -> core_pb::CidrRange {
    core_pb::CidrRange {
        address_prefix: ip.into(),
        prefix_len: Some(len),
    }
}

fn err_of(r: VResult<RbacConfig>) -> String {
    match r {
        Ok(c) => panic!("accepted {c:?}"),
        Err(e) => e.to_string(),
    }
}

/// Two configs are equal when their bytes are, whatever the policy.
#[test]
fn configs_compare_by_their_source() {
    let a = config(
        rbac_pb::rbac::Action::Allow,
        vec![("p", policy(vec![path_perm("/a")], vec![any_principal()]))],
    );
    let b = config(
        rbac_pb::rbac::Action::Allow,
        vec![("p", policy(vec![path_perm("/b")], vec![any_principal()]))],
    );
    assert_eq!(
        validate_filter(&a, "r").unwrap(),
        validate_filter(&a, "other").unwrap()
    );
    assert_ne!(
        validate_filter(&a, "r").unwrap(),
        validate_filter(&b, "r").unwrap()
    );
}

/// An override that doesn't decode, an unknown action and a CEL config
/// are refused.
#[test]
fn undecodable_or_unknown_configs_are_refused() {
    let err = validate_per_route(b"\xff\xff", "r").unwrap_err();
    assert!(
        err.message().contains("cannot decode RBACPerRoute"),
        "{err}"
    );
    let mut unknown =
        filter_pb::Rbac::decode(config(rbac_pb::rbac::Action::Allow, vec![]).as_slice()).unwrap();
    unknown.rules.as_mut().unwrap().action = 9;
    let err = validate_filter(&unknown.encode_to_vec(), "r").unwrap_err();
    assert!(err.message().contains("unknown RBAC action 9"), "{err}");
    let mut cel = policy(vec![path_perm("/x")], vec![any_principal()]);
    cel.cel_config = Some(Default::default());
    let err =
        validate_filter(&config(rbac_pb::rbac::Action::Allow, vec![("p", cel)]), "r").unwrap_err();
    assert!(
        err.to_string().contains("cel_config is not supported"),
        "{err}"
    );
}

/// A per-route override with a config validates it like the filter's.
#[test]
fn a_per_route_override_takes_its_config() {
    let bytes = filter_pb::RbacPerRoute {
        rbac: Some(filter_pb::Rbac {
            rules: Some(rbac_rules_deny_all()),
            ..Default::default()
        }),
    }
    .encode_to_vec();
    let c = validate_per_route(&bytes, "r").unwrap();
    assert!(!allowed(&c, "/a.S/M", &[]));
}

/// And, Or and Not combine permissions as their names say.
#[test]
fn permission_sets_and_negation() {
    use rbac_pb::permission::{Rule as R, Set};
    let and = with_permission(perm(R::AndRules(Set {
        rules: vec![path_perm("/a.S/M"), any_permission()],
    })))
    .unwrap();
    assert!(allowed(&and, "/a.S/M", &[]));
    assert!(!allowed(&and, "/a.S/N", &[]));
    let or = with_permission(perm(R::OrRules(Set {
        rules: vec![path_perm("/a.S/M"), path_perm("/a.S/N")],
    })))
    .unwrap();
    assert!(allowed(&or, "/a.S/N", &[]));
    assert!(!allowed(&or, "/a.S/O", &[]));
    let not = with_permission(perm(R::NotRule(Box::new(path_perm("/a.S/M"))))).unwrap();
    assert!(!allowed(&not, "/a.S/M", &[]));
    assert!(allowed(&not, "/a.S/N", &[]));
    // An invalid member invalidates the set.
    let err = err_of(with_permission(perm(R::OrRules(Set {
        rules: vec![perm(R::Matcher(Default::default()))],
    }))));
    assert!(err.contains("unsupported permission"), "{err}");
}

/// Header permissions match like header principals.
#[test]
fn header_permissions() {
    use route_pb::header_matcher::HeaderMatchSpecifier as S;
    let rbac_pb::Principal {
        identifier: Some(rbac_pb::principal::Identifier::Header(h)),
    } = header_matcher("x-user", S::ExactMatch("admin".into()), false)
    else {
        unreachable!()
    };
    let c = with_permission(perm(rbac_pb::permission::Rule::Header(h))).unwrap();
    assert!(allowed(&c, "/a.S/M", &[("x-user", "admin")]));
    assert!(!allowed(&c, "/a.S/M", &[("x-user", "guest")]));
}

/// Destination address and port permissions validate; a call with no
/// connection addresses matches none of them.
#[test]
fn destination_permissions() {
    use rbac_pb::permission::Rule as R;
    for rule in [
        R::DestinationIp(cidr_pb("10.0.0.0", 8)),
        R::DestinationIp(cidr_pb("::1", 128)),
        R::DestinationPort(443),
    ] {
        let c = with_permission(perm(rule.clone())).unwrap();
        assert!(!allowed(&c, "/a.S/M", &[]), "{rule:?}");
    }
    let err = err_of(with_permission(perm(R::DestinationIp(cidr_pb("x", 8)))));
    assert!(err.contains("invalid address \"x\""), "{err}");
}

/// Permissions a gRPC server can't evaluate, or with no rule, are
/// refused.
#[test]
fn unsupported_or_empty_permissions_are_refused() {
    use rbac_pb::permission::Rule as R;
    for rule in [
        Some(R::Matcher(Default::default())),
        Some(R::UriTemplate(Default::default())),
        Some(R::SourcedMetadata(Default::default())),
    ] {
        let err = err_of(with_permission(rbac_pb::Permission { rule }));
        assert!(err.contains("unsupported permission"), "{err}");
    }
    let err = err_of(with_permission(rbac_pb::Permission { rule: None }));
    assert!(err.contains("permission has no rule"), "{err}");
    let err = err_of(with_permission(perm(R::UrlPath(matcher_pb::PathMatcher {
        rule: None,
    }))));
    assert!(err.contains("path matcher has no rule"), "{err}");
}

/// And, Or and Not combine principals as their names say.
#[test]
fn principal_sets_and_negation() {
    use rbac_pb::principal::{Identifier as I, Set};
    let and = with_principal(id(I::AndIds(Set {
        ids: vec![header_principal("x-a", "1"), header_principal("x-b", "2")],
    })))
    .unwrap();
    assert!(allowed(&and, "/a.S/M", &[("x-a", "1"), ("x-b", "2")]));
    assert!(!allowed(&and, "/a.S/M", &[("x-a", "1")]));
    let or = with_principal(id(I::OrIds(Set {
        ids: vec![header_principal("x-a", "1"), header_principal("x-b", "2")],
    })))
    .unwrap();
    assert!(allowed(&or, "/a.S/M", &[("x-b", "2")]));
    assert!(!allowed(&or, "/a.S/M", &[]));
    let not = with_principal(id(I::NotId(Box::new(header_principal("x-a", "1"))))).unwrap();
    assert!(!allowed(&not, "/a.S/M", &[("x-a", "1")]));
    assert!(allowed(&not, "/a.S/M", &[]));
    let err = err_of(with_principal(id(I::AndIds(Set {
        ids: vec![rbac_pb::Principal { identifier: None }],
    }))));
    assert!(err.contains("principal has no identifier"), "{err}");
}

/// Path principals match the call's path.
#[test]
fn path_principals() {
    let c = with_principal(id(rbac_pb::principal::Identifier::UrlPath(
        matcher_pb::PathMatcher {
            rule: Some(matcher_pb::path_matcher::Rule::Path(exact("/a.S/M"))),
        },
    )))
    .unwrap();
    assert!(allowed(&c, "/a.S/M", &[]));
    assert!(!allowed(&c, "/a.S/N", &[]));
}

/// A plaintext call is not authenticated, with or without a principal
/// name.
#[test]
fn authenticated_principals_need_tls() {
    use rbac_pb::principal::{Authenticated, Identifier as I};
    for name in [None, Some(exact("spiffe://a"))] {
        let c = with_principal(id(I::Authenticated(Authenticated {
            principal_name: name.clone(),
        })))
        .unwrap();
        assert!(!allowed(&c, "/a.S/M", &[]), "{name:?}");
    }
    let invalid = matcher_pb::StringMatcher {
        match_pattern: None,
        ignore_case: false,
    };
    assert!(
        with_principal(id(I::Authenticated(Authenticated {
            principal_name: Some(invalid),
        })))
        .is_err()
    );
}

/// Source address principals validate (IPv4 and IPv6, a too long prefix
/// clamped); a call with no connection addresses matches none of them,
/// and their negation matches it.
#[test]
fn source_address_principals() {
    use rbac_pb::principal::Identifier as I;
    for identifier in [
        I::SourceIp(cidr_pb("10.0.0.0", 8)),
        I::DirectRemoteIp(cidr_pb("2001:db8::", 32)),
        I::RemoteIp(cidr_pb("10.0.0.1", 99)),
        I::RemoteIp(core_pb::CidrRange {
            address_prefix: "::".into(),
            prefix_len: None,
        }),
    ] {
        let c = with_principal(id(identifier.clone())).unwrap();
        assert!(!allowed(&c, "/a.S/M", &[]), "{identifier:?}");
        let not = with_principal(id(I::NotId(Box::new(id(identifier))))).unwrap();
        assert!(allowed(&not, "/a.S/M", &[]));
    }
    let err = err_of(with_principal(id(I::SourceIp(cidr_pb("10.0.0", 8)))));
    assert!(err.contains("invalid address"), "{err}");
}

/// A metadata principal never matches: a gRPC server has no metadata.
#[test]
fn metadata_principals_never_match() {
    let c = with_principal(id(rbac_pb::principal::Identifier::Metadata(
        Default::default(),
    )))
    .unwrap();
    assert!(!allowed(&c, "/a.S/M", &[]));
}

/// Principals a gRPC server has no data for, or with no identifier, are
/// refused.
#[test]
fn unsupported_or_empty_principals_are_refused() {
    use rbac_pb::principal::Identifier as I;
    for identifier in [
        I::SourcedMetadata(Default::default()),
        I::Custom(Default::default()),
    ] {
        let err = err_of(with_principal(id(identifier)));
        assert!(err.contains("unsupported principal"), "{err}");
    }
    let err = err_of(with_principal(rbac_pb::Principal { identifier: None }));
    assert!(err.contains("principal has no identifier"), "{err}");
}

/// Every kind of header matcher, each matching and not.
#[test]
fn header_matcher_kinds() {
    use route_pb::header_matcher::HeaderMatchSpecifier as S;
    let cases: Vec<(S, &str, &str)> = vec![
        (
            S::SafeRegexMatch(matcher_pb::RegexMatcher {
                regex: "a+b".into(),
                ..Default::default()
            }),
            "aab",
            "abc",
        ),
        (
            S::RangeMatch(crate::pb::envoy::r#type::v3::Int64Range { start: 10, end: 20 }),
            "15",
            "20",
        ),
        (S::PrefixMatch("pre".into()), "prefix", "suffix"),
        (S::SuffixMatch("fix".into()), "suffix", "fixed"),
        (S::ContainsMatch("mid".into()), "amidst", "muddle"),
        (
            S::StringMatch(matcher_pb::StringMatcher {
                match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(
                    "Exact".into(),
                )),
                ignore_case: true,
            }),
            "exact",
            "inexact",
        ),
    ];
    for (spec, yes, no) in cases {
        let c = with_principal(header_matcher("x-h", spec.clone(), false)).unwrap();
        assert!(allowed(&c, "/a.S/M", &[("x-h", yes)]), "{spec:?} {yes}");
        assert!(!allowed(&c, "/a.S/M", &[("x-h", no)]), "{spec:?} {no}");
    }
    // An invalid header matcher is refused.
    assert!(
        with_principal(header_matcher(
            "x-h",
            S::SafeRegexMatch(matcher_pb::RegexMatcher {
                regex: "(".into(),
                ..Default::default()
            }),
            false,
        ))
        .is_err()
    );
}

/// An invalid member anywhere in a permission or principal tree makes
/// the config invalid.
#[test]
fn nested_invalid_rules_are_refused() {
    use rbac_pb::permission::{Rule as R, Set as PSet};
    use rbac_pb::principal::{Identifier as I, Set as ISet};
    use route_pb::header_matcher::HeaderMatchSpecifier as S;
    let empty = || rbac_pb::Permission { rule: None };
    let no_id = || rbac_pb::Principal { identifier: None };
    let invalid_string = || matcher_pb::StringMatcher {
        match_pattern: None,
        ignore_case: false,
    };
    let bad_regex = || {
        header_matcher(
            "x-h",
            S::SafeRegexMatch(matcher_pb::RegexMatcher {
                regex: "(".into(),
                ..Default::default()
            }),
            false,
        )
    };
    let rbac_pb::Principal {
        identifier: Some(I::Header(bad_header)),
    } = bad_regex()
    else {
        unreachable!()
    };
    let bad_path = || matcher_pb::PathMatcher {
        rule: Some(matcher_pb::path_matcher::Rule::Path(invalid_string())),
    };
    for p in [
        perm(R::AndRules(PSet {
            rules: vec![empty()],
        })),
        perm(R::NotRule(Box::new(empty()))),
        perm(R::Header(bad_header)),
        perm(R::RequestedServerName(invalid_string())),
        perm(R::UrlPath(bad_path())),
    ] {
        assert!(with_permission(p.clone()).is_err(), "{p:?}");
    }
    for i in [
        id(I::OrIds(ISet { ids: vec![no_id()] })),
        id(I::NotId(Box::new(no_id()))),
        id(I::DirectRemoteIp(cidr_pb("bad", 8))),
        id(I::RemoteIp(cidr_pb("bad", 8))),
        id(I::UrlPath(bad_path())),
    ] {
        assert!(with_principal(i.clone()).is_err(), "{i:?}");
    }
    // The same in a per-route override.
    let bytes = filter_pb::RbacPerRoute {
        rbac: Some(filter_pb::Rbac {
            matcher: Some(Default::default()),
            ..Default::default()
        }),
    }
    .encode_to_vec();
    let err = validate_per_route(&bytes, "r").unwrap_err();
    assert!(err.message().contains("matcher is not supported"), "{err}");
}
