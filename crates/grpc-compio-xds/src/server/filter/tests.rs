use super::*;
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::extensions::filters::http::rbac::v3 as rbac_filter_pb;
use crate::resource::DecodeContext;
use crate::resource::testutil::any;
use crate::server::listener::tests::{rbac_rules, serve_prefix};
use crate::server::listener::{ServerFilterConfig, ServerHttpFilter};
use grpc_compio::Code;

fn rc(vhosts: Vec<route_pb::VirtualHost>) -> RouteConfiguration {
    let pb = route_pb::RouteConfiguration {
        name: "rc".into(),
        virtual_hosts: vhosts,
        ..Default::default()
    };
    let ctx = DecodeContext {
        experiments: crate::resource::experiments::Experiments::all(),
        ..DecodeContext::default()
    };
    crate::resource::route::validate(pb, &ctx).unwrap()
}

fn vhost(domains: &[&str], routes: Vec<route_pb::Route>) -> route_pb::VirtualHost {
    route_pb::VirtualHost {
        name: domains.join(","),
        domains: domains.iter().map(|d| d.to_string()).collect(),
        routes,
        ..Default::default()
    }
}

fn rbac_override(deny: bool, paths: &[&str]) -> prost_types::Any {
    any(
        crate::server::rbac::RBAC_PER_ROUTE_TYPE,
        &rbac_filter_pb::RbacPerRoute {
            rbac: Some(rbac_filter_pb::Rbac {
                rules: Some(rbac_rules(deny, paths)),
                ..Default::default()
            }),
        },
    )
}

/// A filter over inline `routes`, with an RBAC filter `authz` that
/// denies `/a.S/Secret`.
fn filter(routes: RouteConfiguration) -> ChainFilter {
    let rbac = crate::server::rbac::tests_support::deny(&["/a.S/Secret"]);
    let hcm = ServerHttpConnectionManager {
        routes: RouteSource::Inline(routes),
        http_filters: vec![
            ServerHttpFilter {
                name: "authz".into(),
                config: ServerFilterConfig::Rbac(rbac),
            },
            ServerHttpFilter {
                name: "router".into(),
                config: ServerFilterConfig::Router,
            },
        ],
    };
    ChainFilter::new(&hcm, |_| unreachable!("inline routes"))
}

fn check(f: &ChainFilter, authority: &str, path: &str, headers: &[(&str, &str)]) -> Code {
    let mut request = http::Request::builder().uri(format!("http://{authority}{path}"));
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    let (head, ()) = request.body(()).unwrap().into_parts();
    match f.check(&IncomingCall::new(&head)) {
        Ok(()) => Code::Ok,
        Err(status) => status.code(),
    }
}

#[test]
fn the_virtual_host_is_chosen_by_authority() {
    let f = filter(rc(vec![vhost(
        &["api.example.com"],
        vec![serve_prefix("/")],
    )]));
    assert_eq!(check(&f, "api.example.com", "/a.S/M", &[]), Code::Ok);
    assert_eq!(
        check(&f, "other.example.com", "/a.S/M", &[]),
        Code::Unavailable
    );
}

#[test]
fn routes_match_by_path_headers_and_fraction() {
    // Fractions draw from the runtime's random numbers.
    grpc_compio::rt::test(|| async {
        let mut by_header = serve_prefix("/a.S/");
        by_header
            .r#match
            .as_mut()
            .unwrap()
            .headers
            .push(route_pb::HeaderMatcher {
                name: "x-tenant".into(),
                header_match_specifier: Some(
                    route_pb::header_matcher::HeaderMatchSpecifier::PresentMatch(true),
                ),
                ..Default::default()
            });
        let mut never = serve_prefix("/b.S/");
        never.r#match.as_mut().unwrap().runtime_fraction = Some(
            crate::pb::envoy::config::core::v3::RuntimeFractionalPercent {
                default_value: Some(crate::pb::envoy::r#type::v3::FractionalPercent {
                    numerator: 0,
                    denominator: 0,
                }),
                ..Default::default()
            },
        );
        let f = filter(rc(vec![vhost(&["*"], vec![by_header, never])]));
        assert_eq!(check(&f, "svc", "/a.S/M", &[("x-tenant", "t")]), Code::Ok);
        assert_eq!(check(&f, "svc", "/a.S/M", &[]), Code::Unavailable);
        assert_eq!(check(&f, "svc", "/b.S/M", &[]), Code::Unavailable);
    });
}

#[test]
fn overrides_take_the_most_specific() {
    // The vhost lets Secret through; the /a.S/Lock route denies Lock.
    let mut lock = serve_prefix("/a.S/Lock");
    lock.typed_per_filter_config
        .insert("authz".into(), rbac_override(true, &["/a.S/Lock"]));
    // The /a.S/Off route turns the filter off.
    let mut off = serve_prefix("/a.S/Off");
    off.typed_per_filter_config.insert(
        "authz".into(),
        any(
            "envoy.config.route.v3.FilterConfig",
            &route_pb::FilterConfig {
                disabled: true,
                ..Default::default()
            },
        ),
    );
    let mut vh = vhost(&["*"], vec![lock, off, serve_prefix("/")]);
    vh.typed_per_filter_config
        .insert("authz".into(), rbac_override(true, &["/a.S/Nothing"]));
    let f = filter(rc(vec![vh]));
    assert_eq!(
        check(&f, "svc", "/a.S/Secret", &[]),
        Code::Ok,
        "vhost override"
    );
    assert_eq!(check(&f, "svc", "/a.S/Lock", &[]), Code::PermissionDenied);
    assert_eq!(check(&f, "svc", "/a.S/Off", &[]), Code::Ok);
    // Without overrides the filter's own config applies.
    let plain = filter(rc(vec![vhost(&["*"], vec![serve_prefix("/")])]));
    assert_eq!(
        check(&plain, "svc", "/a.S/Secret", &[]),
        Code::PermissionDenied
    );
}

#[test]
fn routes_from_rds_must_be_there() {
    let cell: RdsCell = Default::default();
    let hcm = ServerHttpConnectionManager {
        routes: RouteSource::Rds("r".into()),
        http_filters: vec![ServerHttpFilter {
            name: "router".into(),
            config: ServerFilterConfig::Router,
        }],
    };
    let f = ChainFilter::new(&hcm, |name| {
        assert_eq!(name, "r");
        cell.clone()
    });
    assert_eq!(check(&f, "svc", "/a.S/M", &[]), Code::Unavailable);
    *cell.borrow_mut() = Rds::Unavailable("invalid".into());
    assert_eq!(check(&f, "svc", "/a.S/M", &[]), Code::Unavailable);
    *cell.borrow_mut() = Rds::Ready(Rc::new(rc(vec![vhost(&["*"], vec![serve_prefix("/")])])));
    assert_eq!(check(&f, "svc", "/a.S/M", &[]), Code::Ok);
}

/// A route for every path that needs header `name` to be `value`.
fn by_header(name: &str, value: &str) -> route_pb::Route {
    let mut route = serve_prefix("/");
    route
        .r#match
        .as_mut()
        .unwrap()
        .headers
        .push(route_pb::HeaderMatcher {
        name: name.into(),
        header_match_specifier: Some(route_pb::header_matcher::HeaderMatchSpecifier::StringMatch(
            crate::pb::envoy::r#type::matcher::v3::StringMatcher {
                match_pattern: Some(
                    crate::pb::envoy::r#type::matcher::v3::string_matcher::MatchPattern::Exact(
                        value.into(),
                    ),
                ),
                ignore_case: false,
            },
        )),
        ..Default::default()
    });
    route
}

/// Route header matchers see `:authority` (and `host`) and `:path`.
#[test]
fn routes_match_the_pseudo_headers() {
    for name in [":authority", "host"] {
        let f = filter(rc(vec![vhost(&["*"], vec![by_header(name, "svc")])]));
        assert_eq!(check(&f, "svc", "/a.S/M", &[]), Code::Ok, "{name}");
        assert_eq!(check(&f, "other", "/a.S/M", &[]), Code::Unavailable);
    }
    let f = filter(rc(vec![vhost(&["*"], vec![by_header(":path", "/a.S/M")])]));
    assert_eq!(check(&f, "svc", "/a.S/M", &[]), Code::Ok);
    assert_eq!(check(&f, "svc", "/a.S/N", &[]), Code::Unavailable);
}

/// A header sent more than once matches as its values joined by `,`.
#[test]
fn repeated_headers_match_joined() {
    let f = filter(rc(vec![vhost(&["*"], vec![by_header("x-tag", "a,b")])]));
    assert_eq!(
        check(&f, "svc", "/a.S/M", &[("x-tag", "a"), ("x-tag", "b")]),
        Code::Ok
    );
    assert_eq!(
        check(&f, "svc", "/a.S/M", &[("x-tag", "a")]),
        Code::Unavailable
    );
}

/// An override without a config turns the filter into a no-op on its
/// route.
#[test]
fn an_empty_override_allows_everything() {
    let mut open = serve_prefix("/");
    open.typed_per_filter_config.insert(
        "authz".into(),
        any(
            crate::server::rbac::RBAC_PER_ROUTE_TYPE,
            &rbac_filter_pb::RbacPerRoute { rbac: None },
        ),
    );
    let f = filter(rc(vec![vhost(&["*"], vec![open])]));
    assert_eq!(check(&f, "svc", "/a.S/Secret", &[]), Code::Ok);
}

/// A header value that is not text matches no route header matcher,
/// first or later.
#[test]
fn binary_header_values_match_nothing() {
    let f = filter(rc(vec![vhost(&["*"], vec![by_header("x-tag", "a,b")])]));
    let binary = http::HeaderValue::from_bytes(b"\xff").unwrap();
    for values in [
        vec![binary.clone()],
        vec![http::HeaderValue::from_static("a"), binary],
    ] {
        let mut request = http::Request::builder().uri("http://svc/a.S/M");
        for v in values {
            request = request.header("x-tag", v);
        }
        let (head, ()) = request.body(()).unwrap().into_parts();
        let status = f.check(&IncomingCall::new(&head)).unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
    }
}

/// gRFC A103: a composite filter runs the server filters its matcher
/// picks, skips, or fails the call when nothing matches or it picked a
/// filter servers don't run; a route's override replaces its matcher.
#[test]
fn composite_filters_run_what_they_pick() {
    use crate::resource::composite::tests::{
        etec, execute, extension, fault_abort, matcher, rbac_deny_all, skip,
    };
    use crate::resource::composite::{EXTENSION_WITH_MATCHER_PER_ROUTE_TYPE, Side, top_level};
    use crate::resource::filter::nested;
    use prost::Message;
    let composite = top_level(
        Some(
            &extension(Some(matcher(vec![
                ("deny", execute(vec![etec("r", rbac_deny_all())], None)),
                ("skip", skip()),
                // An RBAC filter without rules allows the call.
                (
                    "allow",
                    execute(
                        vec![etec(
                            "r",
                            any(
                                crate::server::rbac::RBAC_TYPE,
                                &rbac_filter_pb::Rbac::default(),
                            ),
                        )],
                        None,
                    ),
                ),
                // A composite in the composite, which denies too.
                (
                    "nested",
                    execute(
                        vec![etec(
                            "inner",
                            any(
                                crate::resource::composite::EXTENSION_WITH_MATCHER_TYPE,
                                &extension(Some(matcher(vec![(
                                    "nested",
                                    execute(vec![etec("r", rbac_deny_all())], None),
                                )]))),
                            ),
                        )],
                        None,
                    ),
                ),
            ])))
            .encode_to_vec(),
        ),
        Side::Server,
        1,
        &crate::resource::experiments::Experiments::all(),
        &nested,
    )
    .unwrap();
    // A route whose override picks a fault filter, which servers can't run.
    let mut faulty = serve_prefix("/f.S/");
    faulty.typed_per_filter_config.insert(
        "composite".into(),
        any(
            EXTENSION_WITH_MATCHER_PER_ROUTE_TYPE,
            &crate::pb::envoy::extensions::common::matching::v3::ExtensionWithMatcherPerRoute {
                xds_matcher: Some(matcher(vec![(
                    "fault",
                    execute(vec![etec("f", fault_abort())], None),
                )])),
            },
        ),
    );
    // And one that turns it off.
    let mut off = serve_prefix("/o.S/");
    off.typed_per_filter_config.insert(
        "composite".into(),
        any(
            "envoy.config.route.v3.FilterConfig",
            &route_pb::FilterConfig {
                disabled: true,
                ..Default::default()
            },
        ),
    );
    let hcm = ServerHttpConnectionManager {
        routes: RouteSource::Inline(rc(vec![vhost(
            &["*"],
            vec![faulty, off, serve_prefix("/")],
        )])),
        http_filters: vec![
            ServerHttpFilter {
                name: "composite".into(),
                config: ServerFilterConfig::Composite(composite),
            },
            ServerHttpFilter {
                name: "router".into(),
                config: ServerFilterConfig::Router,
            },
        ],
    };
    let f = ChainFilter::new(&hcm, |_| unreachable!("inline routes"));
    assert_eq!(check(&f, "svc", "/a.S/M", &[("x-mode", "skip")]), Code::Ok);
    assert_eq!(check(&f, "svc", "/a.S/M", &[("x-mode", "allow")]), Code::Ok);
    assert_eq!(
        check(&f, "svc", "/a.S/M", &[("x-mode", "deny")]),
        Code::PermissionDenied
    );
    assert_eq!(
        check(&f, "svc", "/a.S/M", &[("x-mode", "nested")]),
        Code::PermissionDenied
    );
    assert_eq!(check(&f, "svc", "/a.S/M", &[]), Code::Unavailable);
    assert_eq!(
        check(&f, "svc", "/f.S/M", &[("x-mode", "fault")]),
        Code::Unavailable
    );
    // The override replaced the matcher: "skip" matches nothing there.
    assert_eq!(
        check(&f, "svc", "/f.S/M", &[("x-mode", "skip")]),
        Code::Unavailable
    );
    assert_eq!(check(&f, "svc", "/o.S/M", &[]), Code::Ok);
}
