//! The policy model built in code: matchers, principals, permissions and
//! their combinations, as gRFC A41 describes them.

use super::*;
use http::HeaderValue;

/// A call to `/pkg.Svc/Get` on `10.0.0.1:443` from `192.168.1.7:5555`.
struct Call {
    path: &'static str,
    authority: Option<&'static str>,
    headers: HeaderMap,
    peer: Peer,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
}

impl Call {
    fn new() -> Self {
        Call {
            path: "/pkg.Svc/Get",
            authority: Some("svc.example.com:443"),
            headers: HeaderMap::new(),
            peer: Peer::Plaintext,
            local: Some("10.0.0.1:443".parse().unwrap()),
            remote: Some("192.168.1.7:5555".parse().unwrap()),
        }
    }

    fn header(mut self, name: &'static str, value: &str) -> Self {
        self.headers
            .append(name, HeaderValue::from_str(value).unwrap());
        self
    }

    fn facts(&self) -> Facts<'_> {
        Facts {
            path: self.path,
            authority: self.authority,
            method: "POST",
            headers: &self.headers,
            peer: &self.peer,
            local: self.local,
            remote: self.remote,
        }
    }
}

fn cidr(text: &str) -> Cidr {
    let (addr, len) = text.split_once('/').unwrap();
    Cidr::new(addr.parse().unwrap(), len.parse().unwrap()).unwrap()
}

fn principal(p: Principal, call: &Call) -> bool {
    p.matches(&call.facts())
}

fn permission(p: Permission, call: &Call) -> bool {
    p.matches(&call.facts())
}

#[test]
fn string_matchers() {
    let cases: Vec<(StringMatch, &str, bool)> = vec![
        (StringMatch::exact("abc"), "abc", true),
        (StringMatch::exact("abc"), "ABC", false),
        (StringMatch::exact("abc").ignore_case(true), "ABC", true),
        (StringMatch::prefix("ab"), "abc", true),
        (StringMatch::prefix("AB").ignore_case(true), "abc", true),
        (StringMatch::prefix("ab"), "xab", false),
        (StringMatch::suffix("bc"), "abc", true),
        (StringMatch::suffix("BC").ignore_case(true), "abc", true),
        (StringMatch::contains("b"), "abc", true),
        (StringMatch::contains("B"), "abc", false),
        (StringMatch::contains("B").ignore_case(true), "abc", true),
        (StringMatch::contains(""), "", true),
        (StringMatch::present(), "a", true),
        (StringMatch::present(), "", false),
        (StringMatch::custom(|v| v.len() == 3), "abc", true),
        (StringMatch::custom(|v| v.len() == 3), "ab", false),
    ];
    for (matcher, value, expected) in cases {
        assert_eq!(matcher.matches(value), expected, "{matcher:?} on {value:?}");
    }
}

#[test]
fn ranges_of_addresses() {
    let v4 = cidr("192.168.0.0/16");
    assert!(v4.contains("192.168.1.7".parse().unwrap()));
    assert!(!v4.contains("192.169.0.1".parse().unwrap()));
    assert!(!v4.contains("::ffff:192.168.1.7".parse().unwrap()));
    assert!(cidr("0.0.0.0/0").contains("8.8.8.8".parse().unwrap()));
    assert!(cidr("10.0.0.1/32").contains("10.0.0.1".parse().unwrap()));
    assert!(!cidr("10.0.0.1/32").contains("10.0.0.2".parse().unwrap()));
    let v6 = cidr("2001:db8::/32");
    assert!(v6.contains("2001:db8::1".parse().unwrap()));
    assert!(!v6.contains("2001:db9::1".parse().unwrap()));
    assert!(cidr("::/0").contains("::1".parse().unwrap()));
    assert_eq!(
        Cidr::new("10.0.0.0".parse().unwrap(), 33),
        Err(CidrError::PrefixTooLong(33))
    );
    assert!(Cidr::new("::".parse().unwrap(), 128).is_ok());
    assert!(Cidr::new("::".parse().unwrap(), 129).is_err());
}

#[test]
fn header_matchers() {
    let call = Call::new()
        .header("x-n", "42")
        .header("te", "trailers")
        .header("x-tag", "a")
        .header("x-tag", "b");
    let cases = [
        (HeaderMatch::value("x-n", StringMatch::exact("42")), true),
        (HeaderMatch::value("X-N", StringMatch::exact("42")), true),
        (HeaderMatch::value("x-tag", StringMatch::exact("a,b")), true),
        (
            HeaderMatch::value("x-missing", StringMatch::present()),
            false,
        ),
        (HeaderMatch::present("x-n", true), true),
        (HeaderMatch::present("x-missing", true), false),
        (HeaderMatch::present("x-missing", false), true),
        (HeaderMatch::range("x-n", 40, 43), true),
        (HeaderMatch::range("x-n", 40, 42), false),
        (HeaderMatch::range("x-tag", 0, 100), false),
        (HeaderMatch::range("x-missing", 0, 100), false),
        (
            HeaderMatch::value("x-n", StringMatch::exact("42")).invert(true),
            false,
        ),
        // A missing header matches no value test, even inverted (gRFC A41);
        // an inverted presence test is the other way round.
        (
            HeaderMatch::value("x-missing", StringMatch::present()).invert(true),
            false,
        ),
        (HeaderMatch::present("x-missing", true).invert(true), true),
        (HeaderMatch::present("x-n", true).invert(true), false),
        (HeaderMatch::range("x-missing", 0, 9).invert(true), false),
        // `te` is the transport's: never seen (gRFC A41).
        (HeaderMatch::present("te", true), false),
        (HeaderMatch::present("te", false), true),
        // The pseudo-headers are the request's.
        (
            HeaderMatch::value(":path", StringMatch::exact("/pkg.Svc/Get")),
            true,
        ),
        (
            HeaderMatch::value(":method", StringMatch::exact("POST")),
            true,
        ),
        (
            HeaderMatch::value(":authority", StringMatch::prefix("svc.example.com")),
            true,
        ),
        (
            HeaderMatch::value("host", StringMatch::prefix("svc.example.com")),
            true,
        ),
    ];
    for (matcher, expected) in cases {
        let debug = format!("{matcher:?}");
        assert_eq!(matcher.matches(&call.facts()), expected, "{debug}");
    }
}

#[test]
fn principals() {
    let plain = Call::new();
    let mut anonymous = Call::new();
    anonymous.peer = Peer::Tls(Vec::new());
    let mut admin = Call::new();
    admin.peer = Peer::Tls(vec!["spiffe://x/admin".into(), "CN=admin".into()]);

    assert!(principal(Principal::Any, &plain));
    // Authenticated without a name: any TLS peer.
    assert!(!principal(Principal::Authenticated(None), &plain));
    assert!(principal(Principal::Authenticated(None), &anonymous));
    assert!(principal(Principal::Authenticated(None), &admin));
    let named = || Principal::Authenticated(Some(StringMatch::exact("CN=admin")));
    assert!(!principal(named(), &plain));
    assert!(!principal(named(), &anonymous));
    assert!(principal(named(), &admin));
    let empty = || Principal::Authenticated(Some(StringMatch::exact("")));
    assert!(principal(empty(), &anonymous));
    assert!(!principal(empty(), &admin));

    for range in [
        Principal::SourceIp(cidr("192.168.0.0/16")),
        Principal::DirectRemoteIp(cidr("192.168.0.0/16")),
        Principal::RemoteIp(cidr("192.168.0.0/16")),
    ] {
        assert!(principal(range, &plain));
    }
    assert!(!principal(Principal::SourceIp(cidr("10.0.0.0/8")), &plain));
    let mut unix = Call::new();
    unix.remote = None;
    assert!(!principal(Principal::SourceIp(cidr("0.0.0.0/0")), &unix));

    assert!(principal(
        Principal::Path(StringMatch::prefix("/pkg.")),
        &plain
    ));
    assert!(principal(
        Principal::Header(HeaderMatch::present("x-a", false)),
        &plain
    ));
}

#[test]
fn permissions() {
    let call = Call::new().header("x-a", "1");
    assert!(permission(Permission::Any, &call));
    assert!(permission(
        Permission::Path(StringMatch::exact("/pkg.Svc/Get")),
        &call
    ));
    assert!(!permission(
        Permission::Path(StringMatch::exact("/pkg.Svc/Put")),
        &call
    ));
    assert!(permission(
        Permission::Header(HeaderMatch::value("x-a", StringMatch::exact("1"))),
        &call
    ));
    assert!(permission(
        Permission::DestinationIp(cidr("10.0.0.0/24")),
        &call
    ));
    assert!(!permission(
        Permission::DestinationIp(cidr("10.0.1.0/24")),
        &call
    ));
    assert!(permission(Permission::DestinationPort(443), &call));
    assert!(!permission(Permission::DestinationPort(80), &call));
    assert!(permission(
        Permission::DestinationPortRange(400, 444),
        &call
    ));
    assert!(permission(
        Permission::DestinationPortRange(443, 65536),
        &call
    ));
    assert!(!permission(
        Permission::DestinationPortRange(400, 443),
        &call
    ));
    let mut no_address = Call::new();
    no_address.local = None;
    assert!(!permission(Permission::DestinationPort(443), &no_address));
}

#[test]
fn and_or_not() {
    let call = Call::new();
    let yes = || Permission::Any;
    let no = || Permission::Path(StringMatch::exact("/x"));
    assert!(permission(Permission::And(vec![yes(), yes()]), &call));
    assert!(!permission(Permission::And(vec![yes(), no()]), &call));
    assert!(permission(Permission::And(vec![]), &call));
    assert!(permission(Permission::Or(vec![no(), yes()]), &call));
    assert!(!permission(Permission::Or(vec![no(), no()]), &call));
    assert!(!permission(Permission::Or(vec![]), &call));
    assert!(permission(Permission::Not(Box::new(no())), &call));
    assert!(!permission(Permission::Not(Box::new(yes())), &call));

    let p_yes = || Principal::Any;
    let p_no = || Principal::Path(StringMatch::exact("/x"));
    assert!(principal(Principal::And(vec![p_yes(), p_yes()]), &call));
    assert!(!principal(Principal::And(vec![p_yes(), p_no()]), &call));
    assert!(principal(Principal::Or(vec![p_no(), p_yes()]), &call));
    assert!(principal(Principal::Not(Box::new(p_no())), &call));
}

#[test]
fn a_rule_needs_a_principal_and_a_permission() {
    let call = Call::new();
    let decide = |rule: Rule| {
        AuthorizationPolicy::new("p")
            .allow_rule(rule)
            .decide(&call.facts())
    };
    let allowed = Decision::Allow { rule: "r".into() };
    let denied = Decision::Deny { rule: None };
    assert_eq!(decide(Rule::new("r")), denied);
    assert_eq!(decide(Rule::new("r").principal(Principal::Any)), denied);
    assert_eq!(decide(Rule::new("r").permission(Permission::Any)), denied);
    assert_eq!(
        decide(
            Rule::new("r")
                .principal(Principal::Any)
                .permission(Permission::Any)
        ),
        allowed
    );
    // Any principal and any permission.
    assert_eq!(
        decide(
            Rule::new("r")
                .principal(Principal::Path(StringMatch::exact("/x")))
                .principal(Principal::Any)
                .permission(Permission::DestinationPort(1))
                .permission(Permission::DestinationPort(443))
        ),
        allowed
    );
}

#[test]
fn a_deny_only_policy_allows_the_rest_with_an_any_rule() {
    // As an xDS RBAC filter with action DENY.
    let policy = AuthorizationPolicy::new("deny-filter")
        .deny_rule(
            Rule::new("blocked")
                .principal(Principal::SourceIp(cidr("192.168.0.0/16")))
                .permission(Permission::Path(StringMatch::suffix("/Delete"))),
        )
        .allow_rule(
            Rule::new("rest")
                .principal(Principal::Any)
                .permission(Permission::Any),
        );
    let mut call = Call::new();
    assert_eq!(
        policy.decide(&call.facts()),
        Decision::Allow {
            rule: "rest".into()
        }
    );
    call.path = "/pkg.Svc/Delete";
    assert_eq!(
        policy.decide(&call.facts()),
        Decision::Deny {
            rule: Some("blocked".into())
        }
    );
    assert!(!policy.needs_principals());
}

#[test]
fn only_named_authenticated_principals_need_the_certificate() {
    let rule = |p: Principal| {
        AuthorizationPolicy::new("p")
            .allow_rule(Rule::new("r").principal(p).permission(Permission::Any))
    };
    assert!(!rule(Principal::Any).needs_principals());
    assert!(!rule(Principal::Authenticated(None)).needs_principals());
    assert!(rule(Principal::Authenticated(Some(StringMatch::present()))).needs_principals());
    assert!(
        rule(Principal::Not(Box::new(Principal::Or(vec![
            Principal::Authenticated(Some(StringMatch::present()))
        ]))))
        .needs_principals()
    );
}

/// Each matcher kind describes itself, with the case rule when it has one.
#[test]
fn string_matchers_debug() {
    let cases = [
        (StringMatch::exact("a"), "exact \"a\""),
        (
            StringMatch::prefix("a").ignore_case(true),
            "prefix \"a\" (any case)",
        ),
        (StringMatch::suffix("a"), "suffix \"a\""),
        (StringMatch::contains("a"), "contains \"a\""),
        (StringMatch::present(), "present"),
        (StringMatch::custom(|_| true), "custom"),
    ];
    for (matcher, debug) in cases {
        assert_eq!(format!("{matcher:?}"), debug);
    }
}

/// A rule keeps its name.
#[test]
fn rule_names() {
    assert_eq!(Rule::new("allow-get").name(), "allow-get");
}

/// Without an authority in the URI, `:authority` is read from `host`.
#[test]
fn authority_falls_back_to_the_host_header() {
    let mut call = Call::new().header("host", "fallback.example.com");
    call.authority = None;
    let matcher = HeaderMatch::value(":authority", StringMatch::exact("fallback.example.com"));
    assert!(matcher.matches(&call.facts()));
}
