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
        metadata: Default::default(),
    }
}

fn locality(zone: &str, weight: u32, eps: Vec<Endpoint>) -> LocalityEndpoints {
    LocalityEndpoints {
        locality: loc(zone),
        weight,
        endpoints: eps,
        metadata: Default::default(),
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
    assert!(
        imp.get("telemetryLabels").is_none(),
        "none without metadata"
    );
}

#[test]
fn the_cluster_impl_gets_the_csm_telemetry_labels() {
    let (name, mut entry) = eds_config(
        "c",
        vec![vec![locality(
            "a",
            1,
            vec![ep("10.0.0.1:1", 1, HealthStatus::Healthy)],
        )]],
    );
    let cluster = &mut entry.as_mut().unwrap().cluster;
    let mut labelled = (**cluster).clone();
    labelled
        .telemetry_labels
        .insert("service_name".into(), "svc".into());
    *cluster = Rc::new(labelled);
    let cfg = config(vec![(name, entry)]);
    let tree = PriorityNamer::default()
        .build(&cfg, "c", &BTreeMap::new())
        .unwrap();
    let j = tree.to_json();
    let imp = &j["priority_experimental"]["children"]["c[child0]"]["config"][0]["xds_cluster_impl_experimental"];
    assert_eq!(imp["telemetryLabels"], json!({"service_name": "svc"}));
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
        metric_names_for_computing_utilization: vec!["named_metrics.foo".into()],
    }));
    assert_eq!(w["weighted_round_robin"]["blackoutPeriod"], "1.500000000s");
    assert_eq!(
        w["weighted_round_robin"]["metricNamesForComputingUtilization"],
        json!(["named_metrics.foo"])
    );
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

/// The tree JSON carries the EDS service name, load reporting and outlier
/// detection (with both ejection kinds) around the cluster_impl config.
#[test]
fn tree_json_carries_service_name_and_outlier_detection() {
    use crate::resource::cluster::{
        FailurePercentageEjection, OutlierDetection, SuccessRateEjection,
    };
    use std::time::Duration;
    let (name, cc) = eds_config(
        "c",
        vec![vec![locality(
            "a",
            1,
            vec![ep("10.0.0.1:1", 1, HealthStatus::Healthy)],
        )]],
    );
    let mut cc = cc.unwrap();
    let mut cluster = (*cc.cluster).clone();
    cluster.kind = ClusterKind::Eds {
        service_name: Some("svc".into()),
    };
    cluster.lrs_to_self = true;
    cluster.lb_policy = LbPolicy::PickFirst {
        shuffle_address_list: true,
    };
    cluster.outlier_detection = Some(OutlierDetection {
        interval: Duration::from_secs(10),
        base_ejection_time: Duration::from_secs(30),
        max_ejection_time: Duration::from_millis(300_500),
        max_ejection_percent: 10,
        success_rate: Some(SuccessRateEjection {
            stdev_factor: 1900,
            enforcement_percentage: 100,
            minimum_hosts: 5,
            request_volume: 100,
        }),
        failure_percentage: Some(FailurePercentageEjection {
            threshold: 85,
            enforcement_percentage: 0,
            minimum_hosts: 5,
            request_volume: 50,
        }),
    });
    cc.cluster = Rc::new(cluster);
    let cfg = config(vec![(name, Ok(cc))]);
    let t = PriorityNamer::default()
        .build(&cfg, "c", &BTreeMap::new())
        .unwrap();
    assert_eq!(t.priorities[0].eds_service_name.as_deref(), Some("svc"));
    let j = t.to_json();
    let od = &j["priority_experimental"]["children"]["c[child0]"]["config"][0]["outlier_detection_experimental"];
    assert_eq!(od["interval"], "10s");
    assert_eq!(od["baseEjectionTime"], "30s");
    assert_eq!(od["maxEjectionTime"], "300.500000000s");
    assert_eq!(od["maxEjectionPercent"], 10);
    assert_eq!(
        od["successRateEjection"],
        json!({"stdevFactor": 1900, "enforcementPercentage": 100, "minimumHosts": 5, "requestVolume": 100})
    );
    assert_eq!(
        od["failurePercentageEjection"],
        json!({"threshold": 85, "enforcementPercentage": 0, "minimumHosts": 5, "requestVolume": 50})
    );
    let imp = &od["childPolicy"][0]["xds_cluster_impl_experimental"];
    assert_eq!(imp["edsServiceName"], "svc");
    assert_eq!(imp["lrsLoadReportingServer"], json!({}));
    // The ORCA metrics load reports carry go with it (gRFC A85): none here.
    assert_eq!(
        imp["lrsBackendMetricPropagation"]["cpuUtilization"],
        json!(false)
    );
    assert_eq!(
        imp["childPolicy"][0]["xds_override_host_experimental"]["childPolicy"],
        json!([{"pick_first": {"shuffleAddressList": true}}])
    );
}

/// Outlier detection without either ejection kind leaves both out.
#[test]
fn outlier_json_without_ejection_kinds() {
    use crate::resource::cluster::OutlierDetection;
    use std::time::Duration;
    let od = OutlierDetection {
        interval: Duration::from_secs(1),
        base_ejection_time: Duration::from_secs(2),
        max_ejection_time: Duration::from_secs(3),
        max_ejection_percent: 4,
        success_rate: None,
        failure_percentage: None,
    };
    assert_eq!(
        outlier_json(&od, json!({"round_robin": {}})),
        json!({
            "interval": "1s",
            "baseEjectionTime": "2s",
            "maxEjectionTime": "3s",
            "maxEjectionPercent": 4,
            "childPolicy": [{"round_robin": {}}],
        })
    );
}

fn dns_config(name: &str, host: &str) -> (String, Result<ClusterConfig, String>) {
    (
        name.to_owned(),
        Ok(ClusterConfig {
            cluster: cluster(
                name,
                ClusterKind::LogicalDns {
                    host: host.into(),
                    port: 443,
                },
            ),
            children: ClusterChildren::Dns {
                host: host.into(),
                port: 443,
            },
        }),
    )
}

fn aggregate_config(name: &str, leaves: &[&str]) -> (String, Result<ClusterConfig, String>) {
    let leaves: Vec<String> = leaves.iter().map(|l| (*l).to_owned()).collect();
    (
        name.to_owned(),
        Ok(ClusterConfig {
            cluster: cluster(
                name,
                ClusterKind::Aggregate {
                    clusters: leaves.clone(),
                },
            ),
            children: ClusterChildren::Aggregate(leaves),
        }),
    )
}

/// A LOGICAL_DNS cluster for an IPv6 literal brackets it in the hostname;
/// an already bracketed one is kept as is.
#[test]
fn dns_hostname_brackets_ipv6() {
    let cfg = config(vec![dns_config("v6", "::1"), dns_config("b6", "[::2]")]);
    let addrs = |c: &str| BTreeMap::from([(c.to_owned(), vec!["[::1]:443".parse().unwrap()])]);
    let mut namer = PriorityNamer::default();
    let t = namer.build(&cfg, "v6", &addrs("v6")).unwrap();
    assert_eq!(t.endpoints[0].hostname, "[::1]:443");
    let t = PriorityNamer::default()
        .build(&cfg, "b6", &addrs("b6"))
        .unwrap();
    assert_eq!(t.endpoints[0].hostname, "[::2]:443");
}

/// EDS endpoints on a cluster that isn't of the EDS kind take no service
/// name.
#[test]
fn endpoints_on_non_eds_cluster_have_no_service_name() {
    let (name, cc) = eds_config("c", vec![vec![locality("a", 1, vec![])]]);
    let mut cc = cc.unwrap();
    cc.cluster = cluster(
        "c",
        ClusterKind::LogicalDns {
            host: "h".into(),
            port: 1,
        },
    );
    let cfg = config(vec![(name, Ok(cc))]);
    let t = PriorityNamer::default()
        .build(&cfg, "c", &BTreeMap::new())
        .unwrap();
    assert_eq!(t.priorities[0].eds_service_name, None);
}

/// Aggregate leaves missing from the configuration, or themselves
/// aggregates, contribute nothing; the other leaves still do.
#[test]
fn aggregate_skips_missing_and_nested_leaves() {
    let cfg = config(vec![
        aggregate_config("agg", &["missing", "inner", "e"]),
        aggregate_config("inner", &["e"]),
        eds_config("e", vec![vec![locality("a", 1, vec![])]]),
    ]);
    let t = PriorityNamer::default()
        .build(&cfg, "agg", &BTreeMap::new())
        .unwrap();
    let names: Vec<_> = t.priorities.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, ["e[child0]"]);
}

/// A cluster with no priorities and no failing leaf reports that it has no
/// usable endpoints.
#[test]
fn no_priorities_without_reasons_is_no_usable_endpoints() {
    let cfg = config(vec![
        eds_config("empty", vec![]),
        aggregate_config("agg", &["missing"]),
    ]);
    let mut namer = PriorityNamer::default();
    assert_eq!(
        namer.build(&cfg, "empty", &BTreeMap::new()).unwrap_err(),
        "cluster \"empty\" has no usable endpoints"
    );
    assert_eq!(
        namer.build(&cfg, "agg", &BTreeMap::new()).unwrap_err(),
        "cluster \"agg\" has no usable endpoints"
    );
}

/// gRFC A86: with HTTP CONNECT on, an endpoint's proxy is the Address
/// under the proxy key in its metadata, else in its locality's; a value of
/// another type is ignored. Off, no endpoint has a proxy.
#[test]
fn proxies_come_from_endpoint_then_locality_metadata() {
    use crate::resource::{Metadata, MetadataValue};
    const KEY: &str = "envoy.http11_proxy_transport_socket.proxy_address";
    let proxy = |addr: &str| {
        Metadata::from([(
            KEY.to_owned(),
            MetadataValue::Address(addr.parse().unwrap()),
        )])
    };
    let with = |mut e: Endpoint, metadata: Metadata| {
        e.metadata = metadata;
        e
    };
    let mut zone_a = locality(
        "a",
        1,
        vec![
            with(
                ep("10.0.0.1:1", 1, HealthStatus::Healthy),
                proxy("10.9.0.1:3128"),
            ),
            ep("10.0.0.2:1", 1, HealthStatus::Healthy),
            with(
                ep("10.0.0.3:1", 1, HealthStatus::Healthy),
                Metadata::from([(KEY.to_owned(), MetadataValue::Json(json!({})))]),
            ),
        ],
    );
    zone_a.metadata = proxy("10.9.0.2:3128");
    let zone_b = locality("b", 1, vec![ep("10.0.1.1:1", 1, HealthStatus::Healthy)]);
    let build = |http_connect: bool| {
        let (name, mut cc) = eds_config("c", vec![vec![zone_a.clone(), zone_b.clone()]]);
        if let Ok(cc) = &mut cc {
            let mut cluster = (*cc.cluster).clone();
            cluster.http_connect = http_connect;
            cc.cluster = Rc::new(cluster);
        }
        let cfg = config(vec![(name, cc)]);
        let tree = PriorityNamer::default()
            .build(&cfg, "c", &BTreeMap::new())
            .unwrap();
        tree.endpoints
            .iter()
            .map(|e| (e.addresses[0].to_string(), e.proxy.map(|p| p.to_string())))
            .collect::<Vec<_>>()
    };
    let some = |s: &str| Some(s.to_owned());
    assert_eq!(
        build(true),
        [
            ("10.0.0.1:1".to_owned(), some("10.9.0.1:3128")),
            ("10.0.0.2:1".to_owned(), some("10.9.0.2:3128")),
            ("10.0.0.3:1".to_owned(), some("10.9.0.2:3128")),
            ("10.0.1.1:1".to_owned(), None),
        ]
    );
    assert!(build(false).iter().all(|(_, proxy)| proxy.is_none()));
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
