use super::*;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use crate::pb::envoy::r#type::v3 as type_pb;
use crate::resource::testutil::{any, dur};
use route_pb::route::Action;
use route_pb::route_action::ClusterSpecifier;
use route_pb::route_match::PathSpecifier;

fn route_to(cluster: &str) -> route_pb::Route {
    route_pb::Route {
        r#match: Some(route_pb::RouteMatch {
            path_specifier: Some(PathSpecifier::Prefix("/".into())),
            ..Default::default()
        }),
        action: Some(Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(ClusterSpecifier::Cluster(cluster.into())),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn rc_with(routes: Vec<route_pb::Route>) -> route_pb::RouteConfiguration {
    route_pb::RouteConfiguration {
        name: "rc".into(),
        virtual_hosts: vec![route_pb::VirtualHost {
            name: "vh".into(),
            domains: vec!["*".into()],
            routes,
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn check(rc: route_pb::RouteConfiguration) -> VResult<RouteConfiguration> {
    let bytes = prost::Message::encode_to_vec(&rc);
    let (name, r) = decode(&bytes, &DecodeContext::default()).unwrap();
    assert_eq!(name, rc.name);
    r
}

fn check_err(rc: route_pb::RouteConfiguration, want: &str) {
    let err = check(rc).unwrap_err();
    assert!(err.message().contains(want), "got {err}, want {want:?}");
}

fn only_route(rc: &RouteConfiguration) -> &Route {
    assert_eq!(rc.virtual_hosts[0].routes.len(), 1);
    &rc.virtual_hosts[0].routes[0]
}

fn forward(r: &Route) -> &ForwardAction {
    match &r.action {
        RouteAction::Forward(f) => f,
        other => panic!("{other:?}"),
    }
}

/// A route to `c` whose action sets `auto_host_rewrite` to `rewrite`, or
/// leaves it unset.
fn rewriting_route(rewrite: Option<bool>) -> route_pb::RouteConfiguration {
    use route_pb::route_action::HostRewriteSpecifier;
    let mut r = route_to("c");
    if let (Some(Action::Route(a)), Some(rewrite)) = (&mut r.action, rewrite) {
        a.host_rewrite_specifier = Some(HostRewriteSpecifier::AutoHostRewrite(rewrite));
    }
    rc_with(vec![r])
}

/// Whether the only route of `rc` rewrites authorities, decoded from a
/// server that is `trusted` or not.
fn rewrites(rc: route_pb::RouteConfiguration, trusted: bool) -> bool {
    let ctx = DecodeContext {
        trusted_xds_server: trusted,
        ..DecodeContext::default()
    };
    let bytes = prost::Message::encode_to_vec(&rc);
    let (_, r) = decode(&bytes, &ctx).unwrap();
    forward(only_route(&r.unwrap())).auto_host_rewrite
}

#[test]
fn auto_host_rewrite_is_kept_only_from_a_trusted_server() {
    // gRFC A81: the field is read only when the server is trusted.
    assert!(rewrites(rewriting_route(Some(true)), true));
    assert!(!rewrites(rewriting_route(Some(true)), false));
    assert!(!rewrites(rewriting_route(Some(false)), true));
    assert!(!rewrites(rewriting_route(None), true));
    // Other host rewrites are ignored, as gRPC does.
    let mut rc = rewriting_route(None);
    if let Some(Action::Route(a)) = &mut rc.virtual_hosts[0].routes[0].action {
        a.host_rewrite_specifier =
            Some(route_pb::route_action::HostRewriteSpecifier::HostRewriteLiteral("x".into()));
    }
    assert!(!rewrites(rc, true));
}

#[test]
fn simple_route() {
    let rc = check(rc_with(vec![route_to("c1")])).unwrap();
    let r = only_route(&rc);
    assert_eq!(r.matcher.path, PathMatch::Prefix("/".into()));
    assert!(r.matcher.case_sensitive);
    assert_eq!(forward(r).clusters, ClusterTarget::Cluster("c1".into()));
    assert_eq!(forward(r).retry_policy, None);
}

#[test]
fn path_matching() {
    let mk = |p: PathMatch, case_sensitive| RouteMatch {
        path: p,
        case_sensitive,
        headers: vec![],
        fraction_per_million: None,
    };
    let m = mk(PathMatch::Prefix("/svc/".into()), true);
    assert!(m.matches_path("/svc/M") && !m.matches_path("/SVC/M"));
    let m = mk(PathMatch::Prefix("/svc/".into()), false);
    assert!(m.matches_path("/SVC/M"));
    let m = mk(PathMatch::Path("/svc/M".into()), true);
    assert!(m.matches_path("/svc/M") && !m.matches_path("/svc/m"));
    let m = mk(PathMatch::Path("/svc/M".into()), false);
    assert!(m.matches_path("/svc/m"));
    let m = mk(PathMatch::Regex(Regex::new("/svc/.*").unwrap()), true);
    assert!(m.matches_path("/svc/x") && !m.matches_path("/other/svc/x"));
}

#[test]
fn full_route() {
    let mut r = route_to("unused");
    let m = r.r#match.as_mut().unwrap();
    m.path_specifier = Some(PathSpecifier::SafeRegex(matcher_pb::RegexMatcher {
        regex: "/a/.*".into(),
        engine_type: None,
    }));
    m.case_sensitive = Some(false);
    m.headers = vec![route_pb::HeaderMatcher {
        name: "k".into(),
        header_match_specifier: Some(route_pb::header_matcher::HeaderMatchSpecifier::ExactMatch(
            "v".into(),
        )),
        ..Default::default()
    }];
    m.runtime_fraction = Some(core_pb::RuntimeFractionalPercent {
        default_value: Some(type_pb::FractionalPercent {
            numerator: 30,
            denominator: 0,
        }),
        runtime_key: String::new(),
    });
    r.action = Some(Action::Route(route_pb::RouteAction {
        cluster_specifier: Some(ClusterSpecifier::WeightedClusters(
            route_pb::WeightedCluster {
                clusters: vec![
                    route_pb::weighted_cluster::ClusterWeight {
                        name: "a".into(),
                        weight: Some(3),
                        ..Default::default()
                    },
                    route_pb::weighted_cluster::ClusterWeight {
                        name: "zero".into(),
                        weight: Some(0),
                        ..Default::default()
                    },
                    route_pb::weighted_cluster::ClusterWeight {
                        name: "b".into(),
                        weight: Some(7),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )),
        max_stream_duration: Some(route_pb::route_action::MaxStreamDuration {
            max_stream_duration: Some(dur(10, 0)),
            grpc_timeout_header_max: Some(dur(3, 0)),
            grpc_timeout_header_offset: None,
        }),
        retry_policy: Some(route_pb::RetryPolicy {
            retry_on: "cancelled, unavailable,5xx,unavailable".into(),
            num_retries: Some(3),
            retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
                base_interval: Some(dur(0, 100_000_000)),
                max_interval: None,
            }),
            ..Default::default()
        }),
        hash_policy: vec![
            route_pb::route_action::HashPolicy {
                terminal: true,
                policy_specifier: Some(
                    route_pb::route_action::hash_policy::PolicySpecifier::Header(
                        route_pb::route_action::hash_policy::Header {
                            header_name: "X-User".into(),
                            regex_rewrite: Some(matcher_pb::RegexMatchAndSubstitute {
                                pattern: Some(matcher_pb::RegexMatcher {
                                    regex: "([a-z]+)-([0-9]+)".into(),
                                    engine_type: None,
                                }),
                                substitution: "\\2:\\1".into(),
                            }),
                        },
                    ),
                ),
            },
            route_pb::route_action::HashPolicy {
                terminal: false,
                policy_specifier: Some(
                    route_pb::route_action::hash_policy::PolicySpecifier::FilterState(
                        route_pb::route_action::hash_policy::FilterState {
                            key: CHANNEL_ID_KEY.into(),
                        },
                    ),
                ),
            },
            route_pb::route_action::HashPolicy {
                terminal: false,
                policy_specifier: Some(
                    route_pb::route_action::hash_policy::PolicySpecifier::Cookie(Default::default()),
                ),
            },
        ],
        ..Default::default()
    }));
    let rc = check(rc_with(vec![r])).unwrap();
    let r = only_route(&rc);
    assert!(!r.matcher.case_sensitive);
    assert!(matches!(r.matcher.path, PathMatch::Regex(_)));
    assert_eq!(r.matcher.headers.len(), 1);
    assert_eq!(r.matcher.fraction_per_million, Some(300_000));
    let f = forward(r);
    assert_eq!(
        f.clusters,
        ClusterTarget::Weighted(vec![
            WeightedCluster {
                name: "a".into(),
                weight: 3
            },
            WeightedCluster {
                name: "b".into(),
                weight: 7
            },
        ])
    );
    assert_eq!(f.max_stream_duration, Some(Duration::from_secs(10)));
    assert_eq!(f.grpc_timeout_header_max, Some(Duration::from_secs(3)));
    assert_eq!(
        f.retry_policy,
        Some(RetryPolicy {
            retry_on: vec![Code::Cancelled, Code::Unavailable],
            max_attempts: 4,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(1),
        })
    );
    assert_eq!(f.hash_policies.len(), 2);
    assert!(f.hash_policies[0].terminal);
    match &f.hash_policies[0].kind {
        HashPolicyKind::Header { name, rewrite } => {
            assert_eq!(name, "x-user");
            assert_eq!(rewrite.as_ref().unwrap().apply("ab-12 cd-3"), "12:ab 3:cd");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(f.hash_policies[1].kind, HashPolicyKind::ChannelId);
}

#[test]
fn vhost_retry_policy_is_inherited() {
    let mut rc = rc_with(vec![route_to("c")]);
    rc.virtual_hosts[0].retry_policy = Some(route_pb::RetryPolicy {
        retry_on: "internal".into(),
        ..Default::default()
    });
    let rc = check(rc).unwrap();
    let want = RetryPolicy {
        retry_on: vec![Code::Internal],
        max_attempts: 2,
        initial_backoff: Duration::from_millis(25),
        max_backoff: Duration::from_millis(250),
    };
    assert_eq!(rc.virtual_hosts[0].retry_policy, Some(want.clone()));
    assert_eq!(forward(only_route(&rc)).retry_policy, Some(want));
}

#[test]
fn skipped_routes() {
    let mut q = route_to("q");
    q.r#match.as_mut().unwrap().query_parameters = vec![route_pb::QueryParameterMatcher {
        name: "x".into(),
        ..Default::default()
    }];
    let mut connect = route_to("connect");
    connect.r#match.as_mut().unwrap().path_specifier =
        Some(PathSpecifier::ConnectMatcher(Default::default()));
    let mut header = route_to("h");
    header.action = Some(Action::Route(route_pb::RouteAction {
        cluster_specifier: Some(ClusterSpecifier::ClusterHeader("x".into())),
        ..Default::default()
    }));
    let rc = check(rc_with(vec![q, connect, header, route_to("kept")])).unwrap();
    assert_eq!(
        forward(only_route(&rc)).clusters,
        ClusterTarget::Cluster("kept".into())
    );
}

#[test]
fn non_forwarding_actions() {
    let mut r = route_to("x");
    r.action = Some(Action::NonForwardingAction(Default::default()));
    let mut d = route_to("x");
    d.action = Some(Action::DirectResponse(Default::default()));
    let rc = check(rc_with(vec![r, d])).unwrap();
    assert!(
        rc.virtual_hosts[0]
            .routes
            .iter()
            .all(|r| r.action == RouteAction::NonForwarding)
    );
}

fn plugin(name: &str, type_name: &str, optional: bool) -> route_pb::ClusterSpecifierPlugin {
    route_pb::ClusterSpecifierPlugin {
        extension: Some(core_pb::TypedExtensionConfig {
            name: name.into(),
            typed_config: Some(any(type_name, &core_pb::Locality::default())),
        }),
        is_optional: optional,
    }
}

fn route_to_plugin(name: &str) -> route_pb::Route {
    let mut r = route_to("x");
    r.action = Some(Action::Route(route_pb::RouteAction {
        cluster_specifier: Some(ClusterSpecifier::ClusterSpecifierPlugin(name.into())),
        ..Default::default()
    }));
    r
}

#[test]
fn cluster_specifier_plugins() {
    let mut rc = rc_with(vec![route_to_plugin("opt"), route_to_plugin("rls")]);
    rc.cluster_specifier_plugins = vec![
        plugin("rls", RLS_PLUGIN_TYPE, false),
        plugin("opt", "some.Unknown", true),
    ];
    let got = check(rc).unwrap();
    assert_eq!(
        forward(only_route(&got)).clusters,
        ClusterTarget::Plugin("rls".into())
    );
    assert_eq!(
        got.cluster_specifier_plugins["rls"].type_name,
        RLS_PLUGIN_TYPE
    );

    let mut rc = rc_with(vec![]);
    rc.cluster_specifier_plugins = vec![plugin("x", "some.Unknown", false)];
    check_err(rc, "unsupported plugin type");

    let mut rc = rc_with(vec![]);
    rc.cluster_specifier_plugins = vec![
        plugin("x", RLS_PLUGIN_TYPE, false),
        plugin("x", RLS_PLUGIN_TYPE, false),
    ];
    check_err(rc, "duplicate plugin name");

    check_err(
        rc_with(vec![route_to_plugin("missing")]),
        "unknown cluster specifier plugin",
    );
}

#[test]
fn filter_overrides() {
    let mut r = route_to("c");
    r.typed_per_filter_config.insert(
        "f".into(),
        any(
            FILTER_CONFIG_TYPE,
            &route_pb::FilterConfig {
                config: None,
                is_optional: true,
                disabled: false,
            },
        ),
    );
    check(rc_with(vec![r])).unwrap();

    let mut r = route_to("c");
    r.typed_per_filter_config.insert(
        "f".into(),
        any("some.Override", &core_pb::Locality::default()),
    );
    check_err(rc_with(vec![r]), "unsupported override");
}

#[test]
fn invalid_route_configs() {
    let mut rc = rc_with(vec![]);
    rc.virtual_hosts[0].domains = vec!["a*b".into()];
    check_err(rc, "invalid domain pattern");

    let mut rc = rc_with(vec![]);
    rc.virtual_hosts[0].domains = vec!["*a*".into()];
    check_err(rc, "invalid domain pattern");

    let mut r = route_to("c");
    r.r#match = None;
    check_err(rc_with(vec![r]), "no match");

    let mut r = route_to("c");
    r.r#match.as_mut().unwrap().path_specifier = None;
    check_err(rc_with(vec![r]), "no path_specifier");

    let mut r = route_to("c");
    r.r#match.as_mut().unwrap().path_specifier =
        Some(PathSpecifier::SafeRegex(matcher_pb::RegexMatcher {
            regex: "(".into(),
            engine_type: None,
        }));
    check_err(rc_with(vec![r]), "invalid regex");

    let mut r = route_to("c");
    r.action = None;
    check_err(rc_with(vec![r]), "no action");

    check_err(rc_with(vec![route_to("")]), "empty cluster name");

    let mut r = route_to("c");
    r.action = Some(Action::Route(route_pb::RouteAction::default()));
    check_err(rc_with(vec![r]), "no cluster_specifier");

    let weighted = |ws: Vec<(&str, u32)>| {
        let mut r = route_to("c");
        r.action = Some(Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(ClusterSpecifier::WeightedClusters(
                route_pb::WeightedCluster {
                    clusters: ws
                        .into_iter()
                        .map(|(n, w)| route_pb::weighted_cluster::ClusterWeight {
                            name: n.into(),
                            weight: Some(w),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }));
        rc_with(vec![r])
    };
    check_err(weighted(vec![]), "total weight is zero");
    check_err(weighted(vec![("a", 0)]), "total weight is zero");
    check_err(
        weighted(vec![("a", u32::MAX), ("b", 1)]),
        "exceeds u32::MAX",
    );
    check_err(weighted(vec![("", 1)]), "empty cluster name");

    let retry = |p: route_pb::RetryPolicy| {
        let mut r = route_to("c");
        if let Some(Action::Route(a)) = &mut r.action {
            a.retry_policy = Some(p);
        }
        rc_with(vec![r])
    };
    check_err(
        retry(route_pb::RetryPolicy {
            retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
                base_interval: None,
                max_interval: None,
            }),
            ..Default::default()
        }),
        "no base_interval",
    );
    check_err(
        retry(route_pb::RetryPolicy {
            retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
                base_interval: Some(dur(0, 0)),
                max_interval: None,
            }),
            ..Default::default()
        }),
        "base_interval is zero",
    );
    check_err(
        retry(route_pb::RetryPolicy {
            retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
                base_interval: Some(dur(2, 0)),
                max_interval: Some(dur(1, 0)),
            }),
            ..Default::default()
        }),
        "max_interval is below",
    );

    let mut r = route_to("c");
    if let Some(Action::Route(a)) = &mut r.action {
        a.max_stream_duration = Some(route_pb::route_action::MaxStreamDuration {
            max_stream_duration: Some(dur(-5, 0)),
            ..Default::default()
        });
    }
    check_err(rc_with(vec![r]), "max_stream_duration");

    let mut r = route_to("c");
    r.r#match.as_mut().unwrap().runtime_fraction = Some(core_pb::RuntimeFractionalPercent {
        default_value: Some(type_pb::FractionalPercent {
            numerator: 1,
            denominator: 7,
        }),
        runtime_key: String::new(),
    });
    check_err(rc_with(vec![r]), "runtime_fraction");
}

#[test]
fn virtual_host_selection() {
    let vh = |name: &str, domains: &[&str]| VirtualHost {
        name: name.into(),
        domains: domains.iter().map(|d| d.to_string()).collect(),
        routes: vec![],
        retry_policy: None,
        filter_overrides: Default::default(),
    };
    let rc = RouteConfiguration {
        name: "rc".into(),
        virtual_hosts: vec![
            vh("universal", &["*"]),
            vh("prefix", &["foo.*"]),
            vh("long-prefix", &["foo.bar.*"]),
            vh("suffix", &["*.com"]),
            vh("long-suffix", &["*.example.com"]),
            vh("exact", &["exact.example.com", "Other.Example.Com"]),
        ],
        cluster_specifier_plugins: BTreeMap::new(),
    };
    let pick = |host: &str| rc.find_virtual_host(host).map(|v| v.name.as_str());
    assert_eq!(pick("exact.example.com"), Some("exact"));
    assert_eq!(pick("other.example.com"), Some("exact"));
    assert_eq!(pick("EXACT.example.com"), Some("exact"));
    assert_eq!(pick("a.example.com"), Some("long-suffix"));
    assert_eq!(pick("a.com"), Some("suffix"));
    assert_eq!(pick("foo.bar.baz"), Some("long-prefix"));
    assert_eq!(pick("foo.baz"), Some("prefix"));
    assert_eq!(pick("elsewhere"), Some("universal"));
    // A wildcard must match at least one character.
    assert_eq!(pick(".com"), Some("universal"));

    let none = RouteConfiguration {
        name: "rc".into(),
        virtual_hosts: vec![vh("x", &["x.com"])],
        cluster_specifier_plugins: BTreeMap::new(),
    };
    assert!(none.find_virtual_host("y.com").is_none());
}
