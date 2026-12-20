//! The policy format and its decisions, case by case from gRFC A43.

use super::*;
use crate::authz::rbac::{Decision, Facts, Peer};
use http::{HeaderMap, HeaderValue};

fn policy(json: &str) -> AuthorizationPolicy {
    AuthorizationPolicy::from_json(json).unwrap_or_else(|e| panic!("{e}: {json}"))
}

fn refused(json: &str) -> String {
    match AuthorizationPolicy::from_json(json) {
        Ok(policy) => panic!("accepted {policy:?} from {json}"),
        Err(PolicyError::Invalid(message)) => message,
    }
}

fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.append(
            http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    map
}

fn decide(policy: &AuthorizationPolicy, path: &str, headers: &HeaderMap, peer: &Peer) -> Decision {
    policy.decide(&Facts {
        path,
        authority: None,
        method: "POST",
        headers,
        peer,
        local: None,
        remote: None,
    })
}

fn allowed(policy: &AuthorizationPolicy, path: &str, headers: &HeaderMap, peer: &Peer) -> bool {
    matches!(decide(policy, path, headers, peer), Decision::Allow { .. })
}

fn tls(names: &[&str]) -> Peer {
    Peer::Tls(names.iter().map(|n| n.to_string()).collect())
}

const NONE: &[(&str, &str)] = &[];

// --- Patterns -----------------------------------------------------------------

#[test]
fn patterns_match_exactly_by_prefix_suffix_or_presence() {
    let cases: &[(&str, &str, bool)] = &[
        ("abc", "abc", true),
        ("abc", "abcd", false),
        ("abc", "xabc", false),
        ("abc", "", false),
        ("abc*", "abc", true),
        ("abc*", "abcd", true),
        ("abc*", "xabc", false),
        ("*abc", "abc", true),
        ("*abc", "xabc", true),
        ("*abc", "abcd", false),
        ("*", "a", true),
        ("*", "", false),
        ("", "", true),
        ("", "a", false),
        // A trailing star makes a prefix, even after a leading one.
        ("*abc*", "*abcd", true),
        ("*abc*", "xabcd", false),
        // A star in the middle is a plain character.
        ("a*c", "a*c", true),
        ("a*c", "abc", false),
        // Case matters.
        ("ABC", "abc", false),
    ];
    for &(pattern, value, expected) in cases {
        assert_eq!(
            StringMatch::from_pattern(pattern).matches(value),
            expected,
            "{pattern:?} on {value:?}"
        );
    }
}

// --- Parsing ------------------------------------------------------------------

#[test]
fn the_smallest_policy_denies_everything() {
    let p = policy(r#"{"name": "n", "allow_rules": []}"#);
    assert_eq!(p.name(), "n");
    assert_eq!(
        decide(&p, "/a.B/C", &headers(NONE), &Peer::Plaintext),
        Decision::Deny { rule: None }
    );
    assert!(!p.needs_principals());
}

#[test]
fn a_rule_without_source_or_request_matches_everything() {
    let p = policy(r#"{"name": "n", "allow_rules": [{"name": "all"}]}"#);
    for peer in [Peer::Plaintext, tls(&[]), tls(&["spiffe://x"])] {
        assert_eq!(
            decide(&p, "/a.B/C", &headers(&[("x", "y")]), &peer),
            Decision::Allow { rule: "all".into() }
        );
    }
    // Empty objects and lists ask for nothing either.
    let p = policy(
        r#"{"name": "n", "allow_rules": [{"name": "all",
            "source": {"principals": []},
            "request": {"paths": [], "headers": []}}]}"#,
    );
    assert!(allowed(&p, "/a.B/C", &headers(NONE), &Peer::Plaintext));
}

#[test]
fn required_fields_must_be_present() {
    let cases = [
        (
            r#"{"allow_rules": []}"#,
            "\"name\" of the policy is missing",
        ),
        (r#"{"name": "n"}"#, "\"allow_rules\" is missing"),
        (
            r#"{"name": "n", "allow_rules": [{}]}"#,
            "\"name\" of allow_rules[0] is missing",
        ),
        (
            r#"{"name": "n", "allow_rules": [], "deny_rules": [{"source": {}}]}"#,
            "\"name\" of deny_rules[0] is missing",
        ),
        (
            r#"{"name": "n", "allow_rules": [{"name": "r",
                "request": {"headers": [{"values": ["v"]}]}}]}"#,
            "\"key\" of \"headers\" of the request of allow_rules[0][0] is missing",
        ),
        (
            r#"{"name": "n", "allow_rules": [{"name": "r",
                "request": {"headers": [{"key": "k"}]}}]}"#,
            "\"values\" of \"headers\" of the request of allow_rules[0][0] is missing",
        ),
    ];
    for (json, message) in cases {
        assert_eq!(refused(json), message, "{json}");
    }
}

#[test]
fn fields_must_have_their_types() {
    let cases = [
        r#"[]"#,
        r#""policy""#,
        r#"{"name": 1, "allow_rules": []}"#,
        r#"{"name": null, "allow_rules": []}"#,
        r#"{"name": "n", "allow_rules": {}}"#,
        r#"{"name": "n", "allow_rules": null}"#,
        r#"{"name": "n", "allow_rules": [], "deny_rules": "r"}"#,
        r#"{"name": "n", "allow_rules": ["r"]}"#,
        r#"{"name": "n", "allow_rules": [{"name": ["r"]}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r", "source": []}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r", "source": {"principals": "p"}}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r", "source": {"principals": [1]}}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": "x"}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"paths": "/a"}}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"paths": [null]}}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": {}}}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": ["k"]}}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r",
            "request": {"headers": [{"key": 1, "values": ["v"]}]}}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r",
            "request": {"headers": [{"key": "k", "values": "v"}]}}]}"#,
        r#"{"name": "n", "allow_rules": [{"name": "r",
            "request": {"headers": [{"key": "k", "values": [true]}]}}]}"#,
    ];
    for json in cases {
        refused(json);
    }
}

#[test]
fn unknown_fields_make_the_policy_invalid() {
    let cases = [
        (
            r#"{"name": "n", "allow_rules": [], "audit_options": {}}"#,
            "the policy has an unknown field \"audit_options\"",
        ),
        (
            r#"{"name": "n", "allow_rules": [{"name": "r", "action": "x"}]}"#,
            "allow_rules[0] has an unknown field \"action\"",
        ),
        (
            r#"{"name": "n", "allow_rules": [{"name": "r", "source": {"ips": []}}]}"#,
            "the source of allow_rules[0] has an unknown field \"ips\"",
        ),
        (
            r#"{"name": "n", "allow_rules": [], "deny_rules": [{"name": "r",
                "request": {"methods": []}}]}"#,
            "the request of deny_rules[0] has an unknown field \"methods\"",
        ),
        (
            r#"{"name": "n", "allow_rules": [{"name": "r",
                "request": {"headers": [{"key": "k", "values": ["v"], "invert": true}]}}]}"#,
            "\"headers\" of the request of allow_rules[0][0] has an unknown field \"invert\"",
        ),
    ];
    for (json, message) in cases {
        assert_eq!(refused(json), message, "{json}");
    }
}

#[test]
fn not_json_is_refused() {
    assert!(refused("{").starts_with("not JSON"));
    assert!(refused("").starts_with("not JSON"));
}

#[test]
fn headers_grpc_keeps_to_itself_are_refused() {
    for key in [
        ":path",
        ":authority",
        ":method",
        "grpc-timeout",
        "grpc-encoding",
        "GRPC-Foo",
        "host",
        "Host",
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "TE",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        let json = format!(
            r#"{{"name": "n", "allow_rules": [{{"name": "r",
                "request": {{"headers": [{{"key": "{key}", "values": ["v"]}}]}}}}]}}"#
        );
        let message = refused(&json);
        assert!(message.contains("unsupported header"), "{key}: {message}");
    }
    // Close names are fine.
    for key in [
        "grpcfoo",
        "x-grpc-foo",
        "hostname",
        "x-host",
        "authorization",
    ] {
        policy(&format!(
            r#"{{"name": "n", "allow_rules": [{{"name": "r",
                "request": {{"headers": [{{"key": "{key}", "values": ["v"]}}]}}}}]}}"#
        ));
    }
}

#[test]
fn header_keys_must_be_header_names_and_values_not_empty() {
    let message = refused(
        r#"{"name": "n", "allow_rules": [{"name": "r",
            "request": {"headers": [{"key": "bad key", "values": ["v"]}]}}]}"#,
    );
    assert!(message.contains("invalid header name"), "{message}");
    let message = refused(
        r#"{"name": "n", "allow_rules": [{"name": "r",
            "request": {"headers": [{"key": "k", "values": []}]}}]}"#,
    );
    assert!(message.contains("is empty"), "{message}");
}

#[test]
fn policies_parse_from_str() {
    let p: AuthorizationPolicy = r#"{"name": "n", "allow_rules": []}"#.parse().unwrap();
    assert_eq!(p.name(), "n");
    assert!("{}".parse::<AuthorizationPolicy>().is_err());
    let error = refused("{}");
    assert_eq!(
        PolicyError::Invalid(error).to_string(),
        "invalid authorization policy: \"name\" of the policy is missing"
    );
}

// --- Decisions ----------------------------------------------------------------

#[test]
fn deny_rules_win_over_allow_rules() {
    let p = policy(
        r#"{"name": "n",
            "deny_rules": [{"name": "no-c", "request": {"paths": ["/a.B/C"]}}],
            "allow_rules": [{"name": "all"}]}"#,
    );
    let h = headers(NONE);
    assert_eq!(
        decide(&p, "/a.B/C", &h, &Peer::Plaintext),
        Decision::Deny {
            rule: Some("no-c".into())
        }
    );
    assert_eq!(
        decide(&p, "/a.B/D", &h, &Peer::Plaintext),
        Decision::Allow { rule: "all".into() }
    );
}

#[test]
fn the_first_matching_rule_is_reported() {
    let p = policy(
        r#"{"name": "n", "allow_rules": [
            {"name": "first", "request": {"paths": ["/a.B/*"]}},
            {"name": "second", "request": {"paths": ["*/C"]}}]}"#,
    );
    let h = headers(NONE);
    assert_eq!(
        decide(&p, "/a.B/C", &h, &Peer::Plaintext),
        Decision::Allow {
            rule: "first".into()
        }
    );
    assert_eq!(
        decide(&p, "/x.Y/C", &h, &Peer::Plaintext),
        Decision::Allow {
            rule: "second".into()
        }
    );
    assert_eq!(
        decide(&p, "/x.Y/D", &h, &Peer::Plaintext),
        Decision::Deny { rule: None }
    );
}

#[test]
fn any_path_may_match() {
    let p = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r",
            "request": {"paths": ["/pkg.Svc/Get", "/pkg.Other/*", "*/Health"]}}]}"#,
    );
    let h = headers(NONE);
    for (path, expected) in [
        ("/pkg.Svc/Get", true),
        ("/pkg.Svc/Put", false),
        ("/pkg.Other/Anything", true),
        ("/x.Y/Health", true),
        ("/x.Y/HealthCheck", false),
        ("", false),
    ] {
        assert_eq!(allowed(&p, path, &h, &Peer::Plaintext), expected, "{path}");
    }
}

#[test]
fn every_header_must_match_with_any_of_its_values() {
    let p = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": [
            {"key": "x-team", "values": ["red", "blue"]},
            {"key": "X-Env", "values": ["prod*"]}]}}]}"#,
    );
    let peer = Peer::Plaintext;
    for (pairs, expected) in [
        (&[("x-team", "red"), ("x-env", "prod")][..], true),
        (&[("x-team", "blue"), ("x-env", "production")][..], true),
        (&[("x-team", "green"), ("x-env", "prod")][..], false),
        (&[("x-team", "red")][..], false),
        (&[("x-env", "prod")][..], false),
        (&[("x-team", "Red"), ("x-env", "prod")][..], false),
        (&[][..], false),
    ] {
        assert_eq!(
            allowed(&p, "/a.B/C", &headers(pairs), &peer),
            expected,
            "{pairs:?}"
        );
    }
}

#[test]
fn several_values_of_a_header_are_joined_with_commas() {
    let exact = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": [
            {"key": "x-tag", "values": ["a,b"]}]}}]}"#,
    );
    let peer = Peer::Plaintext;
    assert!(allowed(
        &exact,
        "/a.B/C",
        &headers(&[("x-tag", "a"), ("x-tag", "b")]),
        &peer
    ));
    assert!(!allowed(
        &exact,
        "/a.B/C",
        &headers(&[("x-tag", "a")]),
        &peer
    ));
    assert!(!allowed(
        &exact,
        "/a.B/C",
        &headers(&[("x-tag", "b"), ("x-tag", "a")]),
        &peer
    ));
    // One value that has a comma matches the same way.
    assert!(allowed(
        &exact,
        "/a.B/C",
        &headers(&[("x-tag", "a,b")]),
        &peer
    ));
}

#[test]
fn an_absent_or_empty_header_is_not_present() {
    let present = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": [
            {"key": "x-user", "values": ["*"]}]}}]}"#,
    );
    let empty = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": [
            {"key": "x-user", "values": [""]}]}}]}"#,
    );
    let peer = Peer::Plaintext;
    let absent = headers(NONE);
    let blank = headers(&[("x-user", "")]);
    let someone = headers(&[("x-user", "bob")]);
    assert!(!allowed(&present, "/a.B/C", &absent, &peer));
    assert!(!allowed(&present, "/a.B/C", &blank, &peer));
    assert!(allowed(&present, "/a.B/C", &someone, &peer));
    assert!(!allowed(&empty, "/a.B/C", &absent, &peer));
    assert!(allowed(&empty, "/a.B/C", &blank, &peer));
    assert!(!allowed(&empty, "/a.B/C", &someone, &peer));
}

#[test]
fn a_header_value_that_is_not_text_never_matches() {
    let p = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": [
            {"key": "x-raw", "values": ["*"]}]}}]}"#,
    );
    let mut h = HeaderMap::new();
    h.insert("x-raw", HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap());
    assert!(!allowed(&p, "/a.B/C", &h, &Peer::Plaintext));
}

#[test]
fn binary_headers_match_as_sent_in_base64() {
    let p = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r", "request": {"headers": [
            {"key": "x-id-bin", "values": ["AQID"]}]}}]}"#,
    );
    assert!(allowed(
        &p,
        "/a.B/C",
        &headers(&[("x-id-bin", "AQID")]),
        &Peer::Plaintext
    ));
}

#[test]
fn principals_never_match_without_tls() {
    let p = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r",
            "source": {"principals": ["*", "", "spiffe://x"]}}]}"#,
    );
    assert!(p.needs_principals());
    assert!(!allowed(&p, "/a.B/C", &headers(NONE), &Peer::Plaintext));
}

#[test]
fn a_tls_client_without_a_certificate_is_the_empty_principal() {
    let star =
        policy(r#"{"name": "n", "allow_rules": [{"name": "r", "source": {"principals": ["*"]}}]}"#);
    let empty =
        policy(r#"{"name": "n", "allow_rules": [{"name": "r", "source": {"principals": [""]}}]}"#);
    let h = headers(NONE);
    assert!(!allowed(&star, "/a.B/C", &h, &tls(&[])));
    assert!(allowed(&empty, "/a.B/C", &h, &tls(&[])));
    assert!(allowed(&star, "/a.B/C", &h, &tls(&["CN=client"])));
    assert!(!allowed(&empty, "/a.B/C", &h, &tls(&["CN=client"])));
}

#[test]
fn any_name_of_the_certificate_may_match_any_principal() {
    let p = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r", "source": {"principals": [
            "spiffe://example.org/ns/default/*",
            "*.internal.example.com",
            "CN=admin,O=Example"]}}]}"#,
    );
    let h = headers(NONE);
    for (names, expected) in [
        (&["spiffe://example.org/ns/default/sa/web"][..], true),
        (&["spiffe://example.org/ns/other/sa/web"][..], false),
        (&["spiffe://other", "db.internal.example.com"][..], true),
        (&["internal.example.com"][..], false),
        (&["CN=admin,O=Example"][..], true),
        (&["CN=admin,O=Example,C=US"][..], false),
        (&["x", "y", "CN=admin,O=Example"][..], true),
    ] {
        assert_eq!(
            allowed(&p, "/a.B/C", &h, &tls(names)),
            expected,
            "{names:?}"
        );
    }
}

#[test]
fn source_and_request_must_both_match() {
    let p = policy(
        r#"{"name": "n", "allow_rules": [{"name": "r",
            "source": {"principals": ["spiffe://admin"]},
            "request": {"paths": ["/a.Admin/*"],
                        "headers": [{"key": "x-reason", "values": ["*"]}]}}]}"#,
    );
    let with_reason = headers(&[("x-reason", "fix")]);
    let admin = tls(&["spiffe://admin"]);
    assert!(allowed(&p, "/a.Admin/Reset", &with_reason, &admin));
    assert!(!allowed(&p, "/a.Admin/Reset", &headers(NONE), &admin));
    assert!(!allowed(&p, "/a.User/Get", &with_reason, &admin));
    assert!(!allowed(
        &p,
        "/a.Admin/Reset",
        &with_reason,
        &tls(&["spiffe://user"])
    ));
    assert!(!allowed(
        &p,
        "/a.Admin/Reset",
        &with_reason,
        &Peer::Plaintext
    ));
}

#[test]
fn deny_rules_use_the_same_matching() {
    let p = policy(
        r#"{"name": "n",
            "deny_rules": [{"name": "no-guests", "source": {"principals": ["spiffe://guest/*"]}},
                           {"name": "no-debug", "request": {"headers": [
                               {"key": "x-debug", "values": ["*"]}]}}],
            "allow_rules": [{"name": "all"}]}"#,
    );
    assert!(allowed(&p, "/a.B/C", &headers(NONE), &Peer::Plaintext));
    assert!(allowed(
        &p,
        "/a.B/C",
        &headers(NONE),
        &tls(&["spiffe://user/1"])
    ));
    assert_eq!(
        decide(&p, "/a.B/C", &headers(NONE), &tls(&["spiffe://guest/1"])),
        Decision::Deny {
            rule: Some("no-guests".into())
        }
    );
    assert_eq!(
        decide(
            &p,
            "/a.B/C",
            &headers(&[("x-debug", "1")]),
            &Peer::Plaintext
        ),
        Decision::Deny {
            rule: Some("no-debug".into())
        }
    );
}

/// The example policy of gRFC A43, decided for a few requests.
#[test]
fn the_example_policy_of_the_grfc() {
    let p = policy(
        r#"{
          "name": "example-policy",
          "allow_rules": [
            {
              "name": "admin-access",
              "source": {
                "principals": [
                  "spiffe://foo.com/sa/admin1",
                  "spiffe://foo.com/sa/admin2"
                ]
              },
              "request": { "paths": ["/pkg.service/*"] }
            },
            {
              "name": "dev-access",
              "source": { "principals": ["*", ""] },
              "request": {
                "paths": ["/pkg.service/dev/path/*"],
                "headers": [{ "key": "dev-path", "values": ["/dev/path/*"] }]
              }
            }
          ],
          "deny_rules": [
            { "name": "deny-access", "request": { "paths": ["*/secret"] } }
          ]
        }"#,
    );
    let none = headers(NONE);
    let dev = headers(&[("dev-path", "/dev/path/x")]);
    let admin = tls(&["spiffe://foo.com/sa/admin1"]);
    let user = tls(&["spiffe://foo.com/sa/user"]);
    let anonymous = tls(&[]);
    assert!(allowed(&p, "/pkg.service/Get", &none, &admin));
    assert!(!allowed(&p, "/pkg.service/Get", &none, &user));
    assert_eq!(
        decide(&p, "/pkg.service/secret", &none, &admin),
        Decision::Deny {
            rule: Some("deny-access".into())
        }
    );
    assert!(allowed(&p, "/pkg.service/dev/path/Get", &dev, &user));
    assert!(allowed(&p, "/pkg.service/dev/path/Get", &dev, &anonymous));
    assert!(!allowed(
        &p,
        "/pkg.service/dev/path/Get",
        &dev,
        &Peer::Plaintext
    ));
    assert!(!allowed(&p, "/pkg.service/dev/path/Get", &none, &user));
}

/// gRFC A59: `audit_logging_options` sets the condition and builds the
/// loggers from the registry; only an unknown optional logger is skipped.
#[test]
fn audit_logging_options() {
    use crate::authz::{
        AuditCondition, AuditLogger, AuditLoggerFactory, register_audit_logger_factory,
    };
    use std::sync::Arc;

    /// Loggers that need `{"level": <number>}`.
    struct Leveled;
    impl AuditLoggerFactory for Leveled {
        fn name(&self) -> &str {
            "policy_tests_leveled"
        }
        fn create(
            &self,
            config: &Map<String, Value>,
        ) -> Result<Arc<dyn AuditLogger>, Box<dyn std::error::Error + Send + Sync>> {
            match config.get("level") {
                Some(Value::Number(_)) => Ok(Arc::new(crate::authz::StdoutAuditLogger)),
                _ => Err("\"level\" must be a number".into()),
            }
        }
    }
    register_audit_logger_factory(Leveled);

    let with = |options: &str| {
        format!(
            r#"{{"name": "n", "allow_rules": [{{"name": "r"}}], "audit_logging_options": {options}}}"#
        )
    };
    use AuditCondition::*;
    for (options, condition, loggers) in [
        ("{}", None, 0),
        (r#"{"audit_condition": "NONE"}"#, None, 0),
        (r#"{"audit_condition": "ON_DENY"}"#, OnDeny, 0),
        (r#"{"audit_condition": "ON_ALLOW"}"#, OnAllow, 0),
        (
            r#"{"audit_condition": "ON_DENY_AND_ALLOW", "audit_loggers": []}"#,
            OnDenyAndAllow,
            0,
        ),
        (r#"{"audit_loggers": [{"name": "stdout_logger"}]}"#, None, 1),
        (
            r#"{"audit_condition": "ON_DENY", "audit_loggers": [
                {"name": "unknown", "config": {"level": 3}, "is_optional": true},
                {"name": "stdout_logger", "config": {}, "is_optional": false},
                {"name": "policy_tests_leveled", "config": {"level": 3}, "is_optional": true}]}"#,
            OnDeny,
            2,
        ),
    ] {
        let parsed = policy(&with(options));
        let (got, built) = parsed.auditing();
        assert_eq!((got, built.len()), (condition, loggers), "{options}");
        // No effect on decisions.
        assert_eq!(
            decide(&parsed, "/pkg.Svc/M", &HeaderMap::new(), &Peer::Plaintext),
            Decision::Allow { rule: "r".into() },
            "{options}"
        );
    }
    let cases = [
        (
            r#"{"audit_loggers": [{"name": "unknown"}]}"#,
            "audit_loggers[0] asks for the audit logger \"unknown\", which isn't registered \
             (mark it \"is_optional\" to ignore it)",
        ),
        (
            r#"{"audit_loggers": [{"name": "x", "is_optional": true}, {"name": "y", "is_optional": false}]}"#,
            "audit_loggers[1] asks for the audit logger \"y\", which isn't registered \
             (mark it \"is_optional\" to ignore it)",
        ),
        // A config the factory refuses fails the policy, optional or not.
        (
            r#"{"audit_loggers": [{"name": "policy_tests_leveled", "config": {}, "is_optional": true}]}"#,
            "audit_loggers[0]: the audit logger \"policy_tests_leveled\" refused its config: \
             \"level\" must be a number",
        ),
        // An optional logger is still checked.
        (
            r#"{"audit_loggers": [{"name": "x", "config": [], "is_optional": true}]}"#,
            "\"config\" of audit_loggers[0] must be an object",
        ),
        (
            r#"{"audit_loggers": [{"config": {}, "is_optional": true}]}"#,
            "\"name\" of audit_loggers[0] is missing",
        ),
        (
            r#"{"audit_loggers": [{"name": "x", "is_optional": "yes"}]}"#,
            "\"is_optional\" of audit_loggers[0] must be a boolean",
        ),
        (
            r#"{"audit_loggers": [{"name": "x", "is_optional": true, "level": 1}]}"#,
            "audit_loggers[0] has an unknown field \"level\"",
        ),
        (
            r#"{"audit_condition": "ALWAYS"}"#,
            "\"audit_condition\" of \"audit_logging_options\" is \"ALWAYS\", not one of \
             NONE, ON_DENY, ON_ALLOW, ON_DENY_AND_ALLOW",
        ),
        (
            r#"{"audit_condition": 1}"#,
            "\"audit_condition\" of \"audit_logging_options\" must be a string",
        ),
        (
            r#"{"audit_loggers": {}}"#,
            "\"audit_loggers\" of \"audit_logging_options\" must be an array",
        ),
        (
            r#"{"condition": "NONE"}"#,
            "\"audit_logging_options\" has an unknown field \"condition\"",
        ),
        ("[]", "\"audit_logging_options\" must be an object"),
    ];
    for (options, message) in cases {
        assert_eq!(refused(&with(options)), message, "{options}");
    }
}
