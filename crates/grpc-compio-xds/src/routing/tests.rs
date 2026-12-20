use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::Code;
use grpc_compio::metadata::MetadataMap;

use super::*;
use crate::config::XdsConfig;
use crate::config::dependencies::tests::{forward, listener, prefix_route, route_config};
use crate::resource::filter::HttpFilterConfig;
use crate::resource::listener::RouteSource;
use crate::resource::matcher::{HeaderMatch, HeaderMatcher, Regex};
use crate::resource::route::{ClusterTarget, HashPolicyKind, Route, RouteAction};
use crate::resource::route::{ForwardAction, HashPolicy, PathMatch, RouteMatch, WeightedCluster};
use crate::routing::xxhash::xxh64;

fn table(routes: Vec<Route>, default_timeout: Option<Duration>) -> RouteTable {
    let rc = route_config("rc", vec![(&["*"], routes)]);
    let mut l = (*listener("l", RouteSource::Rds("rc".into()))).clone();
    l.http_connection_manager.max_stream_duration = default_timeout;
    RouteTable::new(Rc::new(XdsConfig {
        listener: Rc::new(l),
        route_config: rc,
        virtual_host: 0,
        clusters: BTreeMap::new(),
        dynamic_clusters: Default::default(),
    }))
}

fn to(c: &str) -> RouteAction {
    forward(ClusterTarget::Cluster(c.into()))
}

fn no_headers(_: &str) -> Option<String> {
    None
}

/// Random numbers from a fixed list, then zeros.
fn rng(values: &[u64]) -> impl FnMut() -> u64 + '_ {
    let i = Cell::new(0);
    move || {
        let v = values.get(i.get()).copied().unwrap_or(0);
        i.set(i.get() + 1);
        v
    }
}

fn header_route(name: &str, m: HeaderMatch, invert: bool, cluster: &str) -> Route {
    let mut r = prefix_route("/", to(cluster));
    r.matcher.headers.push(HeaderMatcher {
        name: name.into(),
        matcher: m,
        invert,
    });
    r
}

#[test]
fn first_matching_route_wins() {
    let t = table(
        vec![
            Route {
                matcher: RouteMatch {
                    path: PathMatch::Path("/pkg.Svc/Exact".into()),
                    case_sensitive: true,
                    headers: vec![],
                    fraction_per_million: None,
                },
                action: to("exact"),
                non_forwarding_action: false,
                filter_overrides: Default::default(),
            },
            Route {
                matcher: RouteMatch {
                    path: PathMatch::Regex(Regex::new("/pkg\\.Svc/R.*").unwrap()),
                    case_sensitive: true,
                    headers: vec![],
                    fraction_per_million: None,
                },
                action: to("regex"),
                non_forwarding_action: false,
                filter_overrides: Default::default(),
            },
            prefix_route("/pkg.Svc/", to("prefix")),
            prefix_route("", to("default")),
        ],
        None,
    );
    let go = |p: &str| {
        t.route(p, &no_headers, 0, &mut rng(&[]))
            .unwrap()
            .child
            .to_string()
    };
    assert_eq!(go("/pkg.Svc/Exact"), "cluster:exact");
    assert_eq!(go("/pkg.Svc/Run"), "cluster:regex");
    assert_eq!(go("/pkg.Svc/Other"), "cluster:prefix");
    assert_eq!(go("/other.Svc/X"), "cluster:default");
    assert_eq!(
        t.children()
            .iter()
            .map(|c| c.to_string())
            .collect::<Vec<_>>(),
        [
            "cluster:default",
            "cluster:exact",
            "cluster:prefix",
            "cluster:regex"
        ]
    );
}

#[test]
fn header_rules() {
    let t = table(
        vec![
            header_route("x-bin", HeaderMatch::Present(true), false, "never-bin"),
            header_route(
                "grpc-timeout",
                HeaderMatch::Present(true),
                false,
                "never-grpc",
            ),
            header_route(
                "content-type",
                HeaderMatch::Exact("application/grpc".into()),
                false,
                "content-type",
            ),
        ],
        None,
    );
    let all = |_: &str| Some("x".to_owned());
    let r = t.route("/a/b", &all, 0, &mut rng(&[])).unwrap();
    assert_eq!(&*r.child, "cluster:content-type");

    let t = table(
        vec![
            header_route(
                "user",
                HeaderMatch::Exact("alice,bob".into()),
                false,
                "both",
            ),
            header_route(
                "user",
                HeaderMatch::Exact("alice".into()),
                true,
                "not-alice",
            ),
            prefix_route("/", to("rest")),
        ],
        None,
    );
    let mut md = MetadataMap::new();
    md.append("user", "alice".parse().unwrap());
    md.append("user", "bob".parse().unwrap());
    assert_eq!(
        &*t.route("/a/b", &md, 0, &mut rng(&[])).unwrap().child,
        "cluster:both"
    );
    let mut md = MetadataMap::new();
    md.insert("user", "carol".parse().unwrap());
    assert_eq!(
        &*t.route("/a/b", &md, 0, &mut rng(&[])).unwrap().child,
        "cluster:not-alice"
    );
    // Inverted matchers don't match absent headers.
    assert_eq!(
        &*t.route("/a/b", &MetadataMap::new(), 0, &mut rng(&[]))
            .unwrap()
            .child,
        "cluster:rest"
    );
}

#[test]
fn runtime_fraction_and_weighted_clusters() {
    let mut half = prefix_route("/", to("half"));
    half.matcher.fraction_per_million = Some(500_000);
    let split = prefix_route(
        "/",
        forward(ClusterTarget::Weighted(vec![
            WeightedCluster {
                name: "a".into(),
                weight: 1,
            },
            WeightedCluster {
                name: "b".into(),
                weight: 3,
            },
        ])),
    );
    let t = table(vec![half, split], None);
    let go = |r: &[u64]| {
        t.route("/x/y", &no_headers, 0, &mut rng(r))
            .unwrap()
            .child
            .to_string()
    };
    assert_eq!(go(&[499_999]), "cluster:half");
    assert_eq!(go(&[1_499_999]), "cluster:half");
    // Not in the fraction; then the weighted pick: 0 → a, 1..=3 → b.
    assert_eq!(go(&[500_000, 0]), "cluster:a");
    assert_eq!(go(&[500_000, 1]), "cluster:b");
    assert_eq!(go(&[500_000, 3]), "cluster:b");
    assert_eq!(go(&[500_000, 4]), "cluster:a");
    assert_eq!(
        t.children()
            .iter()
            .map(|c| c.to_string())
            .collect::<Vec<_>>(),
        ["cluster:a", "cluster:b", "cluster:half"]
    );
}

#[test]
fn no_route_and_non_forwarding() {
    let t = table(vec![prefix_route("/only/", to("c"))], None);
    let err = t
        .route("/other/x", &no_headers, 0, &mut rng(&[]))
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    let t = table(vec![prefix_route("/", RouteAction::NonForwarding)], None);
    let err = t.route("/x/y", &no_headers, 0, &mut rng(&[])).unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(err.message().contains("not a forwarding route"));
}

fn action(f: impl FnOnce(&mut ForwardAction)) -> RouteAction {
    let mut a = match to("c") {
        RouteAction::Forward(f) => f,
        _ => unreachable!(),
    };
    f(&mut a);
    RouteAction::Forward(a)
}

#[test]
fn timeouts() {
    let secs = Duration::from_secs;
    let t = table(vec![prefix_route("/", to("c"))], Some(secs(9)));
    assert_eq!(
        t.route("/a/b", &no_headers, 0, &mut rng(&[]))
            .unwrap()
            .timeout,
        Some(secs(9))
    );
    let t = table(vec![prefix_route("/", to("c"))], Some(Duration::ZERO));
    assert_eq!(
        t.route("/a/b", &no_headers, 0, &mut rng(&[]))
            .unwrap()
            .timeout,
        None
    );
    let r = prefix_route("/", action(|a| a.max_stream_duration = Some(secs(5))));
    let t = table(vec![r], Some(secs(9)));
    assert_eq!(
        t.route("/a/b", &no_headers, 0, &mut rng(&[]))
            .unwrap()
            .timeout,
        Some(secs(5))
    );
    let r = prefix_route(
        "/",
        action(|a| {
            a.max_stream_duration = Some(secs(5));
            a.grpc_timeout_header_max = Some(secs(2));
        }),
    );
    let t = table(vec![r], Some(secs(9)));
    assert_eq!(
        t.route("/a/b", &no_headers, 0, &mut rng(&[]))
            .unwrap()
            .timeout,
        Some(secs(2))
    );
}

#[test]
fn hash_policies() {
    let header = |name: &str, terminal| HashPolicy {
        kind: HashPolicyKind::Header {
            name: name.into(),
            rewrite: None,
        },
        terminal,
    };
    let channel = HashPolicy {
        kind: HashPolicyKind::ChannelId,
        terminal: false,
    };
    let hdrs = |n: &str| match n {
        "user" => Some("alice".to_owned()),
        "x-bin" => Some("ignored".to_owned()),
        _ => None,
    };
    let route_hash = |policies: Vec<HashPolicy>, random: u64| {
        let t = table(
            vec![prefix_route("/", action(|a| a.hash_policies = policies))],
            None,
        );
        t.route("/a/b", &hdrs, 42, &mut rng(&[random]))
            .unwrap()
            .hash
    };
    let alice = xxh64(b"alice", 0);
    assert_eq!(route_hash(vec![header("user", false)], 7), alice);
    // A missing (or binary) header gives no hash; then a random one.
    assert_eq!(route_hash(vec![header("missing", false)], 7), 7);
    assert_eq!(route_hash(vec![header("x-bin", false)], 7), 7);
    // Hashes combine: rotate the previous one left by 1, then XOR.
    assert_eq!(
        route_hash(vec![header("user", false), channel.clone()], 7),
        alice.rotate_left(1) ^ 42
    );
    // A terminal policy that produced a hash ends the list.
    assert_eq!(
        route_hash(vec![header("user", true), channel.clone()], 7),
        alice
    );
    assert_eq!(route_hash(vec![header("missing", true), channel], 7), 42);
}

#[test]
fn service_config() {
    let t = table(
        vec![
            prefix_route("/a", to("c1")),
            prefix_route("/b", forward(ClusterTarget::Plugin("rls".into()))),
            prefix_route(
                "/",
                forward(ClusterTarget::Weighted(vec![
                    WeightedCluster {
                        name: "c1".into(),
                        weight: 1,
                    },
                    WeightedCluster {
                        name: "c2".into(),
                        weight: 1,
                    },
                ])),
            ),
        ],
        None,
    );
    assert_eq!(
        t.service_config_json(),
        serde_json::json!({"loadBalancingConfig": [{"xds_cluster_manager_experimental": {"children": {
            "cluster:c1": {"childPolicy": [{"cds_experimental": {"cluster": "c1"}}]},
            "cluster:c2": {"childPolicy": [{"cds_experimental": {"cluster": "c2"}}]},
        }}}]})
    );
}

#[test]
fn filter_overrides() {
    use crate::resource::filter::{FaultConfig, FilterOverride};
    use crate::resource::listener::HttpFilter;
    use grpc_compio_fault::{AbortSource, FaultAbort, FractionalPercent};

    let fault = |code| {
        HttpFilterConfig::Fault(FaultConfig::new().abort(FaultAbort::new(
            AbortSource::Grpc(code),
            FractionalPercent::all(),
        )))
    };
    let split = action(|a| {
        a.clusters = ClusterTarget::Weighted(vec![
            WeightedCluster {
                name: "a".into(),
                weight: 1,
            },
            WeightedCluster {
                name: "b".into(),
                weight: 1,
            },
        ]);
        a.filter_overrides
            .insert("f".into(), FilterOverride::Config(fault(Code::Internal)));
        a.cluster_filter_overrides.insert(
            "b".into(),
            [("f".to_owned(), FilterOverride::Disabled)].into(),
        );
    });
    let mut t = table(
        vec![prefix_route("/split/", split), prefix_route("/", to("c"))],
        None,
    );
    // The listener runs fault filter "f" (aborting with NOT_FOUND) then the
    // router; the virtual host overrides it with UNAVAILABLE.
    let mut cfg = (**t.config()).clone();
    let mut l = (*cfg.listener).clone();
    l.http_connection_manager.http_filters.insert(
        0,
        HttpFilter {
            name: "f".into(),
            config: fault(Code::NotFound),
        },
    );
    cfg.listener = Rc::new(l);
    let mut rc = (*cfg.route_config).clone();
    rc.virtual_hosts[0]
        .filter_overrides
        .insert("f".into(), FilterOverride::Config(fault(Code::Unavailable)));
    cfg.route_config = Rc::new(rc);
    t = RouteTable::new(Rc::new(cfg));

    let filters = |p: &str, r: &[u64]| t.route(p, &no_headers, 0, &mut rng(r)).unwrap().filters;
    assert_eq!(
        filters("/x/y", &[]),
        vec![(Rc::from("f"), fault(Code::Unavailable))]
    );
    // Route override beats the virtual host's; cluster b disables it.
    assert_eq!(
        filters("/split/y", &[0]),
        vec![(Rc::from("f"), fault(Code::Internal))]
    );
    assert!(filters("/split/y", &[1]).is_empty());
}

/// A header hash policy with a regex rewrite hashes the rewritten value.
#[test]
fn hash_of_a_rewritten_header() {
    use crate::pb::envoy::config::route::v3 as route_pb;
    use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
    use prost::Message;
    use route_pb::route_action::hash_policy::{Header, PolicySpecifier};

    // A rewrite is only made by validating a route's hash policy.
    let rc = route_pb::RouteConfiguration {
        name: "rc".into(),
        virtual_hosts: vec![route_pb::VirtualHost {
            name: "vh".into(),
            domains: vec!["*".into()],
            routes: vec![route_pb::Route {
                r#match: Some(route_pb::RouteMatch {
                    path_specifier: Some(route_pb::route_match::PathSpecifier::Prefix("/".into())),
                    ..Default::default()
                }),
                action: Some(route_pb::route::Action::Route(route_pb::RouteAction {
                    cluster_specifier: Some(route_pb::route_action::ClusterSpecifier::Cluster(
                        "c".into(),
                    )),
                    hash_policy: vec![route_pb::route_action::HashPolicy {
                        policy_specifier: Some(PolicySpecifier::Header(Header {
                            header_name: "user".into(),
                            regex_rewrite: Some(matcher_pb::RegexMatchAndSubstitute {
                                pattern: Some(matcher_pb::RegexMatcher {
                                    regex: "-.*".into(),
                                    engine_type: None,
                                }),
                                substitution: String::new(),
                            }),
                        })),
                        terminal: false,
                    }],
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let (_, rc) = crate::resource::route::decode(&rc.encode_to_vec(), &Default::default()).unwrap();
    let route = rc.unwrap().virtual_hosts[0].routes[0].clone();
    let t = table(vec![route], None);
    let hdrs = |n: &str| (n == "user").then(|| "alice-session-7".to_owned());
    let r = t.route("/a/b", &hdrs, 0, &mut rng(&[7])).unwrap();
    assert_eq!(r.hash, xxh64(b"alice", 0));
}

/// Calls routed to the same child hold equal cluster refs; other children's
/// differ.
#[test]
fn cluster_refs_compare_by_child() {
    let t = table(
        vec![prefix_route("/a/", to("a")), prefix_route("/", to("b"))],
        None,
    );
    let held = |p: &str| {
        t.route(p, &no_headers, 0, &mut rng(&[]))
            .unwrap()
            .cluster_ref
            .unwrap()
    };
    assert_eq!(held("/a/x"), held("/a/y"));
    assert_ne!(held("/a/x"), held("/b/x"));
    assert_eq!(held("/b/x").child(), "cluster:b");
}

/// When the last holder of a retained child's token goes, the resolver's
/// waker is woken.
#[test]
fn releasing_a_retained_child_wakes_the_resolver() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Wake, Waker};

    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let released = Rc::new(Released::default());
    *released.waker.borrow_mut() = Some(Waker::from(flag.clone()));
    let t = table(vec![prefix_route("/", to("c"))], None);
    for token in t.tokens() {
        *token.retained_by.borrow_mut() = Some(released.clone());
    }
    let call = t.route("/a/b", &no_headers, 0, &mut rng(&[])).unwrap();
    drop(t);
    assert!(!released.fired.get(), "a call still holds the child");
    drop(call);
    assert!(released.fired.get());
    assert!(flag.0.load(Ordering::SeqCst));
    assert!(released.waker.borrow().is_none());
}

/// A release before the resolver has waited still marks the child released.
#[test]
fn releasing_a_retained_child_without_a_waker() {
    let released = Rc::new(Released::default());
    let t = table(vec![prefix_route("/", to("c"))], None);
    for token in t.tokens() {
        *token.retained_by.borrow_mut() = Some(released.clone());
    }
    drop(t);
    assert!(released.fired.get());
}
