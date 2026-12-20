use std::collections::BTreeMap;
use std::rc::Rc;

use serde_json::json;

use super::*;
use crate::config::ClusterChildren;
use crate::config::ClusterConfig;
use crate::config::XdsConfig;
use crate::config::dependencies::tests::{cluster, eds, listener, route_config};
use crate::resource::cluster::ClusterKind;
use crate::resource::cluster::LbPolicy;
use crate::resource::endpoint::{ClusterLoadAssignment, Endpoint, LocalityEndpoints};
use crate::resource::endpoint::{DropOverload, HealthStatus, LocalityId};
use crate::resource::listener::RouteSource;

fn loc(zone: &str) -> LocalityId {
    LocalityId {
        region: "r".into(),
        zone: zone.into(),
        sub_zone: String::new(),
    }
}

fn ep(addr: &str, weight: u32, health: HealthStatus) -> Endpoint {
    Endpoint {
        addresses: vec![addr.parse().unwrap()],
        health,
        weight,
        hostname: String::new(),
    }
}

fn locality(zone: &str, weight: u32, eps: Vec<Endpoint>) -> LocalityEndpoints {
    LocalityEndpoints {
        locality: loc(zone),
        weight,
        endpoints: eps,
    }
}

fn eds_config(
    name: &str,
    priorities: Vec<Vec<LocalityEndpoints>>,
) -> (String, Result<ClusterConfig, String>) {
    (
        name.to_owned(),
        Ok(ClusterConfig {
            cluster: eds(name),
            children: ClusterChildren::Endpoints(Ok(Rc::new(ClusterLoadAssignment {
                cluster_name: name.into(),
                priorities,
                drop_overloads: vec![DropOverload {
                    category: "lb".into(),
                    per_million: 10,
                }],
            }))),
        }),
    )
}

fn config(clusters: Vec<(String, Result<ClusterConfig, String>)>) -> XdsConfig {
    XdsConfig {
        listener: listener("l", RouteSource::Rds("rc".into())),
        route_config: route_config("rc", vec![(&["*"], vec![])]),
        virtual_host: 0,
        clusters: clusters.into_iter().collect(),
        dynamic_clusters: Default::default(),
    }
}

#[test]
fn eds_cluster_tree() {
    let cfg = config(vec![eds_config(
        "c",
        vec![
            vec![
                locality(
                    "a",
                    2,
                    vec![
                        ep("10.0.0.1:1", 3, HealthStatus::Healthy),
                        ep("10.0.0.2:1", 1, HealthStatus::Unhealthy),
                    ],
                ),
                locality("b", 5, vec![ep("10.0.0.3:1", 1, HealthStatus::Unknown)]),
            ],
            vec![locality(
                "c",
                1,
                vec![ep("10.0.0.4:1", 1, HealthStatus::Draining)],
            )],
        ],
    )]);
    let mut namer = PriorityNamer::default();
    let tree = namer.build(&cfg, "c", &BTreeMap::new()).unwrap();
    let names: Vec<_> = tree.priorities.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, ["c[child0]", "c[child1]"]);
    assert_eq!(
        tree.priorities[0].localities,
        vec![(loc("a"), 2), (loc("b"), 5)]
    );
    assert!(tree.priorities[0].ignore_reresolution_requests);
    // Unhealthy and draining endpoints are left out; weights multiply.
    assert_eq!(tree.endpoints.len(), 2);
    assert_eq!(tree.endpoints[0].weight, 6);
    assert_eq!(&*tree.endpoints[0].path[0], "c[child0]");
    assert_eq!(tree.endpoints[0].path.len(), 1);
    assert_eq!(*tree.endpoints[0].locality.0, locality_name(&loc("a")));
    assert_eq!(tree.endpoints[0].locality.1, 2);
    assert_eq!(*tree.endpoints[1].locality.0, locality_name(&loc("b")));

    let j = tree.to_json();
    let p = &j["priority_experimental"];
    assert_eq!(p["priorities"], json!(["c[child0]", "c[child1]"]));
    let imp = &p["children"]["c[child0]"]["config"][0]["xds_cluster_impl_experimental"];
    assert_eq!(imp["cluster"], "c");
    assert_eq!(imp["maxConcurrentRequests"], 1024);
    assert_eq!(
        imp["dropCategories"],
        json!([{"category": "lb", "requestsPerMillion": 10}])
    );
    assert_eq!(
        imp["childPolicy"],
        json!([{"xds_override_host_experimental": {
            "overrideHostStatus": ["UNKNOWN", "HEALTHY"],
            "childPolicy": [{"round_robin": {}}],
        }}])
    );
    assert_eq!(
        p["children"]["c[child0]"]["ignoreReresolutionRequests"],
        true
    );
}

#[test]
fn priority_names_follow_localities() {
    let mut namer = PriorityNamer::default();
    let cfg = config(vec![eds_config(
        "c",
        vec![
            vec![locality("a", 1, vec![])],
            vec![locality("b", 1, vec![])],
        ],
    )]);
    let names = |t: &ClusterTree| {
        t.priorities
            .iter()
            .map(|p| p.name.clone())
            .collect::<Vec<_>>()
    };
    let t = namer.build(&cfg, "c", &BTreeMap::new()).unwrap();
    assert_eq!(names(&t), ["c[child0]", "c[child1]"]);

    // A new top priority: the old children keep their names.
    let cfg = config(vec![eds_config(
        "c",
        vec![
            vec![locality("new", 1, vec![])],
            vec![locality("a", 1, vec![])],
            vec![locality("b", 1, vec![])],
        ],
    )]);
    let t = namer.build(&cfg, "c", &BTreeMap::new()).unwrap();
    assert_eq!(names(&t), ["c[child2]", "c[child0]", "c[child1]"]);

    // a and b merge into one priority: it keeps one of their names.
    let cfg = config(vec![eds_config(
        "c",
        vec![vec![locality("a", 1, vec![]), locality("b", 1, vec![])]],
    )]);
    let t = namer.build(&cfg, "c", &BTreeMap::new()).unwrap();
    assert_eq!(names(&t), ["c[child0]"]);
}

#[test]
fn aggregate_and_dns() {
    let mut cfg = config(vec![
        eds_config(
            "e",
            vec![vec![locality(
                "a",
                1,
                vec![ep("10.0.0.1:1", 1, HealthStatus::Healthy)],
            )]],
        ),
        (
            "dns".to_owned(),
            Ok(ClusterConfig {
                cluster: cluster(
                    "dns",
                    ClusterKind::LogicalDns {
                        host: "h".into(),
                        port: 1,
                    },
                ),
                children: ClusterChildren::Dns {
                    host: "h".into(),
                    port: 1,
                },
            }),
        ),
        ("broken".to_owned(), Err("gone".to_owned())),
    ]);
    cfg.clusters.insert(
        "agg".to_owned(),
        Ok(ClusterConfig {
            cluster: cluster(
                "agg",
                ClusterKind::Aggregate {
                    clusters: vec!["dns".into(), "e".into()],
                },
            ),
            children: ClusterChildren::Aggregate(vec!["dns".into(), "broken".into(), "e".into()]),
        }),
    );
    let dns = BTreeMap::from([(
        "dns".to_owned(),
        vec!["10.1.0.1:1".parse().unwrap(), "10.1.0.2:1".parse().unwrap()],
    )]);
    let mut namer = PriorityNamer::default();
    let t = namer.build(&cfg, "agg", &dns).unwrap();
    let names: Vec<_> = t.priorities.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, ["dns[child0]", "e[child0]"]);
    assert!(!t.priorities[0].ignore_reresolution_requests);
    // The DNS cluster is one endpoint with every address (gRFC A61).
    assert_eq!(t.endpoints.len(), 2);
    assert_eq!(&*t.endpoints[0].path[0], "dns[child0]");
    assert_eq!(t.endpoints[0].addresses, dns["dns"]);
    assert_eq!(&*t.endpoints[1].path[0], "e[child0]");
    // The LOGICAL_DNS endpoint takes the name looked up and its port as its
    // hostname (gRFC A81); this EDS endpoint has none.
    let hostnames: Vec<_> = t.endpoints.iter().map(|e| e.hostname.as_str()).collect();
    assert_eq!(hostnames, ["h:1", ""]);
    // No addresses: no endpoint.
    let none = BTreeMap::from([("dns".to_owned(), Vec::new())]);
    assert_eq!(namer.build(&cfg, "agg", &none).unwrap().endpoints.len(), 1);

    assert!(
        namer
            .build(&cfg, "broken", &dns)
            .unwrap_err()
            .contains("gone")
    );
    assert!(namer.build(&cfg, "missing", &dns).is_err());
}

#[test]
fn policy_json() {
    use crate::resource::cluster::WeightedRoundRobinConfig;
    assert_eq!(
        lb_policy_json(&LbPolicy::WrrLocality(Box::new(LbPolicy::LeastRequest {
            choice_count: 3
        }))),
        json!({"wrr_locality_experimental": {"childPolicy": [{"least_request_experimental": {"choiceCount": 3}}]}})
    );
    assert_eq!(
        lb_policy_json(&LbPolicy::RingHash {
            min_ring_size: 1,
            max_ring_size: 2
        }),
        json!({"ring_hash_experimental": {"minRingSize": 1, "maxRingSize": 2}})
    );
    let w = lb_policy_json(&LbPolicy::WeightedRoundRobin(WeightedRoundRobinConfig {
        enable_oob_load_report: false,
        oob_reporting_period: std::time::Duration::from_secs(10),
        blackout_period: std::time::Duration::from_millis(1500),
        weight_expiration_period: std::time::Duration::from_secs(180),
        weight_update_period: std::time::Duration::from_secs(1),
        error_utilization_penalty: 1.0,
    }));
    assert_eq!(w["weighted_round_robin"]["blackoutPeriod"], "1.500000000s");
}

#[test]
fn draining_endpoints_stay_for_sessions() {
    let (name, cc) = eds_config(
        "c",
        vec![vec![locality(
            "a",
            1,
            vec![
                ep("10.0.0.1:1", 1, HealthStatus::Healthy),
                ep("10.0.0.2:1", 1, HealthStatus::Draining),
                ep("10.0.0.3:1", 1, HealthStatus::Unhealthy),
            ],
        )]],
    );
    let mut cc = cc.unwrap();
    let mut cluster = (*cc.cluster).clone();
    cluster.override_host_status = vec![HealthStatus::Healthy, HealthStatus::Draining];
    cc.cluster = Rc::new(cluster);
    let cfg = config(vec![(name, Ok(cc))]);
    let t = PriorityNamer::default()
        .build(&cfg, "c", &BTreeMap::new())
        .unwrap();
    let healths: Vec<_> = t.endpoints.iter().map(|e| e.health).collect();
    assert_eq!(healths, [HealthStatus::Healthy, HealthStatus::Draining]);
    let j = t.to_json();
    let oh = &j["priority_experimental"]["children"]["c[child0]"]["config"][0]["xds_cluster_impl_experimental"]
        ["childPolicy"][0]["xds_override_host_experimental"];
    assert_eq!(oh["overrideHostStatus"], json!(["HEALTHY", "DRAINING"]));
}

// gRFC A113: with GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING on, weights are
// normalized (UQ1.31): locality within priority, times endpoint within
// locality.
#[test]
fn weights_are_normalized_for_weighted_shuffling() {
    let cfg = config(vec![eds_config(
        "c",
        vec![
            vec![
                locality(
                    "a",
                    2,
                    vec![
                        ep("10.0.0.1:1", 1, HealthStatus::Healthy),
                        ep("10.0.0.2:1", 3, HealthStatus::Healthy),
                        // Left out, and out of the sum.
                        ep("10.0.0.5:1", 100, HealthStatus::Unhealthy),
                    ],
                ),
                locality("b", 6, vec![ep("10.0.0.3:1", 0, HealthStatus::Unknown)]),
            ],
            vec![locality(
                "c",
                9,
                vec![ep("10.0.0.4:1", 7, HealthStatus::Healthy)],
            )],
        ],
    )]);
    const ONE: u32 = 1 << 31;
    let weights = |normalize| {
        let mut namer = PriorityNamer::default();
        let tree = namer
            .build_with(&cfg, "c", &BTreeMap::new(), normalize)
            .unwrap();
        tree.endpoints.iter().map(|e| e.weight).collect::<Vec<_>>()
    };
    assert_eq!(
        weights(true),
        [ONE / 4 / 4, ONE / 4 / 4 * 3, ONE / 4 * 3, ONE]
    );
    // Off: the raw product.
    assert_eq!(weights(false), [2, 6, 0, 63]);
    // The default reads the variable, unset in tests.
    let mut namer = PriorityNamer::default();
    let tree = namer.build(&cfg, "c", &BTreeMap::new()).unwrap();
    assert_eq!(tree.endpoints[1].weight, 6);
}

#[test]
fn normalized_weights_round_down_but_not_to_zero() {
    use super::priority_namer::normalized_weight;
    assert_eq!(normalized_weight(1, 1, 1, 1), 1 << 31);
    assert_eq!(normalized_weight(1, 3, 1, 1), (1u64 << 31) as u32 / 3);
    assert_eq!(
        normalized_weight(1, u64::from(u32::MAX), 1, u64::from(u32::MAX)),
        1
    );
    // Zero weights and sums count as 1 (never in validated resources).
    assert_eq!(normalized_weight(0, 0, 0, 0), 1 << 31);
}
