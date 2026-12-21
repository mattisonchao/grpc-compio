use std::collections::{BTreeMap, HashMap};

use grpc_compio::Code;
use prost::Message;

use super::super::filter::FilterOverride;
use super::super::route::*;
use super::super::testutil::{any, dur, expect_errors};
use super::super::{DecodeContext, VResult};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use route_pb::route::Action;
use route_pb::route_action::ClusterSpecifier;
use route_pb::route_action::hash_policy::{Header, PolicySpecifier};

fn route_to(cluster: &str) -> route_pb::Route {
    route_pb::Route {
        r#match: Some(route_pb::RouteMatch {
            path_specifier: Some(route_pb::route_match::PathSpecifier::Prefix("/".into())),
            ..Default::default()
        }),
        action: Some(Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(ClusterSpecifier::Cluster(cluster.into())),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn vhost(routes: Vec<route_pb::Route>) -> route_pb::VirtualHost {
    route_pb::VirtualHost {
        name: "vh".into(),
        domains: vec!["*".into()],
        routes,
        ..Default::default()
    }
}

fn rc(vh: route_pb::VirtualHost) -> route_pb::RouteConfiguration {
    route_pb::RouteConfiguration {
        name: "rc".into(),
        virtual_hosts: vec![vh],
        ..Default::default()
    }
}

fn check(rc: route_pb::RouteConfiguration) -> VResult<RouteConfiguration> {
    decode(&rc.encode_to_vec(), &DecodeContext::default())
        .unwrap()
        .1
}

/// A route config with one route to `c` whose action `f` changes.
fn with_action(f: impl FnOnce(&mut route_pb::RouteAction)) -> route_pb::RouteConfiguration {
    let mut r = route_to("c");
    if let Some(Action::Route(a)) = &mut r.action {
        f(a);
    }
    rc(vhost(vec![r]))
}

fn forward(rc: &RouteConfiguration) -> &ForwardAction {
    match &rc.virtual_hosts[0].routes[0].action {
        RouteAction::Forward(f) => f,
        other => panic!("{other:?}"),
    }
}

fn header_hash(
    rewrite: Option<matcher_pb::RegexMatchAndSubstitute>,
) -> route_pb::route_action::HashPolicy {
    route_pb::route_action::HashPolicy {
        policy_specifier: Some(PolicySpecifier::Header(Header {
            header_name: "X-User".into(),
            regex_rewrite: rewrite,
        })),
        terminal: false,
    }
}

fn rewrite(pattern: Option<&str>, substitution: &str) -> matcher_pb::RegexMatchAndSubstitute {
    matcher_pb::RegexMatchAndSubstitute {
        pattern: pattern.map(|p| matcher_pb::RegexMatcher {
            regex: p.into(),
            engine_type: None,
        }),
        substitution: substitution.into(),
    }
}

fn plugin(extension: Option<core_pb::TypedExtensionConfig>) -> route_pb::ClusterSpecifierPlugin {
    route_pb::ClusterSpecifierPlugin {
        extension,
        is_optional: false,
    }
}

fn weighted_with_overrides(
    overrides: HashMap<String, prost_types::Any>,
) -> route_pb::RouteConfiguration {
    with_action(|a| {
        a.cluster_specifier = Some(ClusterSpecifier::WeightedClusters(
            route_pb::WeightedCluster {
                clusters: vec![route_pb::weighted_cluster::ClusterWeight {
                    name: "w".into(),
                    weight: Some(1),
                    typed_per_filter_config: overrides,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ))
    })
}

fn disabled() -> prost_types::Any {
    any(
        "envoy.config.route.v3.FilterConfig",
        &route_pb::FilterConfig {
            disabled: true,
            ..Default::default()
        },
    )
}

/// Each broken route config is rejected with an error naming what is
/// wrong.
#[test]
fn rejects_invalid_route_configs() {
    let mut empty_domain = vhost(vec![]);
    empty_domain.domains = vec![String::new()];
    let mut bad_vhost_retry = vhost(vec![]);
    bad_vhost_retry.retry_policy = Some(route_pb::RetryPolicy {
        retry_back_off: Some(Default::default()),
        ..Default::default()
    });
    let plugins = |p: route_pb::ClusterSpecifierPlugin| route_pb::RouteConfiguration {
        cluster_specifier_plugins: vec![p],
        ..rc(vhost(vec![]))
    };
    expect_errors(vec![
        ("empty domain", check(rc(empty_domain)), "empty domain"),
        (
            "plugin without extension",
            check(plugins(plugin(None))),
            "cluster_specifier_plugins[0]: no extension",
        ),
        (
            "plugin without typed_config",
            check(plugins(plugin(Some(core_pb::TypedExtensionConfig {
                name: "p".into(),
                typed_config: None,
            })))),
            "cluster_specifier_plugins[0]: no typed_config",
        ),
        (
            "virtual host retry without base interval",
            check(rc(bad_vhost_retry)),
            "retry_policy: retry_back_off has no base_interval",
        ),
        (
            "weighted cluster with a bad override",
            check(weighted_with_overrides(HashMap::from([(
                "f".to_owned(),
                any("some.Unknown", &route_pb::FilterConfig::default()),
            )]))),
            "weighted_clusters[0]: typed_per_filter_config \"f\": unsupported override",
        ),
        (
            "inline cluster specifier plugin",
            check(with_action(|a| {
                a.cluster_specifier = Some(ClusterSpecifier::InlineClusterSpecifierPlugin(
                    Default::default(),
                ))
            })),
            "inline cluster specifier plugins are not supported",
        ),
        (
            "negative grpc_timeout_header_max",
            check(with_action(|a| {
                a.max_stream_duration = Some(route_pb::route_action::MaxStreamDuration {
                    grpc_timeout_header_max: Some(dur(-1, 0)),
                    ..Default::default()
                })
            })),
            "grpc_timeout_header_max: negative duration",
        ),
        (
            "hash rewrite without pattern",
            check(with_action(|a| {
                a.hash_policy = vec![header_hash(Some(rewrite(None, "x")))]
            })),
            "hash_policy[0]: regex_rewrite has no pattern",
        ),
        (
            "hash rewrite with an invalid regex",
            check(with_action(|a| {
                a.hash_policy = vec![header_hash(Some(rewrite(Some("("), "x")))]
            })),
            "hash_policy[0]: invalid regex \"(\"",
        ),
    ]);
}

/// A weighted cluster's overrides are kept under its name.
#[test]
fn weighted_cluster_overrides() {
    let got = check(weighted_with_overrides(HashMap::from([(
        "f".to_owned(),
        disabled(),
    )])))
    .unwrap();
    let want: BTreeMap<String, _> = [(
        "w".to_owned(),
        [("f".to_owned(), FilterOverride::Disabled)].into(),
    )]
    .into();
    assert_eq!(forward(&got).cluster_filter_overrides, want);
}

/// Header hash policies lower-case the header name and keep their regex
/// rewrite, which applies RE2 groups and keeps a literal `$`.
#[test]
fn header_hash_policies_and_rewrites() {
    let got = check(with_action(|a| {
        a.hash_policy = vec![
            header_hash(None),
            header_hash(Some(rewrite(Some("user-(\\d+)"), "$\\1"))),
        ]
    }))
    .unwrap();
    let policies = &forward(&got).hash_policies;
    assert_eq!(
        policies[0].kind,
        HashPolicyKind::Header {
            name: "x-user".into(),
            rewrite: None
        }
    );
    let HashPolicyKind::Header {
        rewrite: Some(rw), ..
    } = &policies[1].kind
    else {
        panic!("{:?}", policies[1]);
    };
    assert_eq!(rw.pattern(), "user-(\\d+)");
    assert_eq!(rw.substitution(), "$\\1");
    assert_eq!(rw.apply("user-42"), "$42");
    assert_eq!(
        format!("{rw:?}"),
        "RegexRewrite { pattern: \"user-(\\\\d+)\", substitution: \"$\\\\1\" }"
    );
    // Equal when pattern and substitution are.
    assert_eq!(&policies[1].kind, &policies[1].kind.clone());
    let other = check(with_action(|a| {
        a.hash_policy = vec![header_hash(Some(rewrite(Some("user-(\\d+)"), "\\1")))]
    }))
    .unwrap();
    assert_ne!(policies[1].kind, forward(&other).hash_policies[0].kind);
}

/// The deadline-exceeded and resource-exhausted retry conditions are
/// understood.
#[test]
fn retry_conditions() {
    let got = check(with_action(|a| {
        a.retry_policy = Some(route_pb::RetryPolicy {
            retry_on: "deadline-exceeded, resource-exhausted".into(),
            ..Default::default()
        })
    }))
    .unwrap();
    assert_eq!(
        forward(&got).retry_policy.as_ref().unwrap().retry_on,
        vec![Code::DeadlineExceeded, Code::ResourceExhausted]
    );
}

/// A worse domain match after a better one doesn't replace it.
#[test]
fn earlier_better_domain_match_wins() {
    let vh = |name: &str, domain: &str| route_pb::VirtualHost {
        name: name.into(),
        domains: vec![domain.into()],
        ..Default::default()
    };
    let got = check(route_pb::RouteConfiguration {
        name: "rc".into(),
        virtual_hosts: vec![vh("exact", "a.example.com"), vh("any", "*")],
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        got.find_virtual_host("a.example.com").unwrap().name,
        "exact"
    );
    assert_eq!(got.find_virtual_host("b.example.com").unwrap().name, "any");
}
