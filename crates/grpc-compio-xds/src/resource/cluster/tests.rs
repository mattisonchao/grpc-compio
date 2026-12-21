use super::*;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use crate::resource::endpoint::tests::{cla, lb_endpoint, locality};
use crate::resource::testutil::{any, dur};
use cluster_pb::cluster::{ClusterDiscoveryType, DiscoveryType};

pub(crate) fn eds_cluster(name: &str, service: &str) -> cluster_pb::Cluster {
    cluster_pb::Cluster {
        name: name.into(),
        cluster_discovery_type: Some(ClusterDiscoveryType::Type(DiscoveryType::Eds as i32)),
        eds_cluster_config: Some(cluster_pb::cluster::EdsClusterConfig {
            eds_config: Some(crate::resource::listener::tests::ads()),
            service_name: service.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn ctx() -> DecodeContext {
    DecodeContext {
        certificate_providers: ["roots".to_owned(), "id".to_owned()].into(),
        trusted_xds_server: false,
        experiments: crate::resource::experiments::Experiments::all(),
        allowed_grpc_services: Default::default(),
    }
}

fn check(c: cluster_pb::Cluster) -> VResult<Cluster> {
    let bytes = c.encode_to_vec();
    let (name, r) = decode(&bytes, &ctx()).unwrap();
    assert_eq!(name, c.name);
    r
}

fn check_err(c: cluster_pb::Cluster, want: &str) {
    let err = check(c).unwrap_err();
    assert!(err.message().contains(want), "got {err}, want {want:?}");
}

#[test]
fn eds_cluster_defaults() {
    let c = check(eds_cluster("c", "")).unwrap();
    assert_eq!(c.kind, ClusterKind::Eds { service_name: None });
    assert_eq!(
        c.lb_policy,
        LbPolicy::WrrLocality(Box::new(LbPolicy::RoundRobin))
    );
    assert_eq!(c.max_concurrent_requests, 1024);
    assert_eq!(c.outlier_detection, None);
    assert_eq!(c.upstream_tls, None);
    assert!(!c.lrs_to_self);

    let c = check(eds_cluster("c", "svc")).unwrap();
    assert_eq!(
        c.kind,
        ClusterKind::Eds {
            service_name: Some("svc".into())
        }
    );
}

#[test]
fn circuit_breaking_and_lrs() {
    let mut c = eds_cluster("c", "");
    c.circuit_breakers = Some(cluster_pb::CircuitBreakers {
        thresholds: vec![
            cluster_pb::circuit_breakers::Thresholds {
                priority: core_pb::RoutingPriority::High as i32,
                max_requests: Some(1),
                ..Default::default()
            },
            cluster_pb::circuit_breakers::Thresholds {
                priority: core_pb::RoutingPriority::Default as i32,
                max_requests: Some(77),
                ..Default::default()
            },
        ],
        ..Default::default()
    });
    c.lrs_server = Some(core_pb::ConfigSource {
        config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Self_(
            Default::default(),
        )),
        ..Default::default()
    });
    let got = check(c).unwrap();
    assert_eq!(got.max_concurrent_requests, 77);
    assert!(got.lrs_to_self);

    let mut c = eds_cluster("c", "");
    c.lrs_server = Some(crate::resource::listener::tests::ads());
    check_err(c, "only self");
}

#[test]
fn logical_dns_cluster() {
    let mut c = eds_cluster("dns", "");
    c.cluster_discovery_type = Some(ClusterDiscoveryType::Type(DiscoveryType::LogicalDns as i32));
    c.load_assignment = Some(cla(
        "dns",
        vec![locality(
            "a",
            0,
            1,
            vec![lb_endpoint("dns.example.com", 443)],
        )],
    ));
    let got = check(c.clone()).unwrap();
    assert_eq!(
        got.kind,
        ClusterKind::LogicalDns {
            host: "dns.example.com".into(),
            port: 443
        }
    );

    c.load_assignment = Some(cla(
        "dns",
        vec![locality(
            "a",
            0,
            1,
            vec![lb_endpoint("a", 1), lb_endpoint("b", 1)],
        )],
    ));
    check_err(c.clone(), "exactly one endpoint");
    c.load_assignment = Some(cla("dns", vec![]));
    check_err(c.clone(), "exactly one locality");
    c.load_assignment = None;
    check_err(c, "no load_assignment");
}

fn aggregate(clusters: &[&str]) -> cluster_pb::Cluster {
    cluster_pb::Cluster {
        name: "agg".into(),
        cluster_discovery_type: Some(ClusterDiscoveryType::ClusterType(
            cluster_pb::cluster::CustomClusterType {
                name: AGGREGATE_CLUSTER_NAME.into(),
                typed_config: Some(any(
                    AGGREGATE_CONFIG_TYPE,
                    &crate::pb::envoy::extensions::clusters::aggregate::v3::ClusterConfig {
                        clusters: clusters.iter().map(|s| s.to_string()).collect(),
                    },
                )),
            },
        )),
        ..Default::default()
    }
}

#[test]
fn aggregate_cluster() {
    let got = check(aggregate(&["a", "b"])).unwrap();
    assert_eq!(
        got.kind,
        ClusterKind::Aggregate {
            clusters: vec!["a".into(), "b".into()]
        }
    );
    check_err(aggregate(&[]), "lists no clusters");
    let mut c = aggregate(&["a"]);
    if let Some(ClusterDiscoveryType::ClusterType(ct)) = &mut c.cluster_discovery_type {
        ct.name = "envoy.clusters.other".into();
    }
    check_err(c, "unsupported custom cluster type");
}

fn with_policies(policies: Vec<prost_types::Any>) -> cluster_pb::Cluster {
    let mut c = eds_cluster("c", "");
    c.load_balancing_policy = Some(policy_list(policies));
    c
}

fn policy_list(policies: Vec<prost_types::Any>) -> cluster_pb::LoadBalancingPolicy {
    cluster_pb::LoadBalancingPolicy {
        policies: policies
            .into_iter()
            .map(|a| cluster_pb::load_balancing_policy::Policy {
                typed_extension_config: Some(core_pb::TypedExtensionConfig {
                    name: "p".into(),
                    typed_config: Some(a),
                }),
            })
            .collect(),
    }
}

#[test]
fn legacy_lb_policies() {
    let mut c = eds_cluster("c", "");
    c.lb_policy = cluster_pb::cluster::LbPolicy::RingHash as i32;
    c.lb_config = Some(cluster_pb::cluster::LbConfig::RingHashLbConfig(
        cluster_pb::cluster::RingHashLbConfig {
            minimum_ring_size: Some(10),
            maximum_ring_size: Some(100),
            hash_function: 0,
        },
    ));
    assert_eq!(
        check(c.clone()).unwrap().lb_policy,
        LbPolicy::RingHash {
            min_ring_size: 10,
            max_ring_size: 100
        }
    );
    c.lb_config = Some(cluster_pb::cluster::LbConfig::RingHashLbConfig(
        cluster_pb::cluster::RingHashLbConfig {
            minimum_ring_size: Some(100),
            maximum_ring_size: Some(10),
            hash_function: 0,
        },
    ));
    check_err(c.clone(), "minimum_ring_size 100 > maximum_ring_size 10");
    c.lb_config = Some(cluster_pb::cluster::LbConfig::RingHashLbConfig(
        cluster_pb::cluster::RingHashLbConfig {
            hash_function: 1,
            ..Default::default()
        },
    ));
    check_err(c.clone(), "only XX_HASH");
    c.lb_config = Some(cluster_pb::cluster::LbConfig::RingHashLbConfig(
        cluster_pb::cluster::RingHashLbConfig {
            maximum_ring_size: Some(MAX_RING_SIZE + 1),
            ..Default::default()
        },
    ));
    check_err(c.clone(), "ring sizes must be");
    c.lb_config = None;
    assert_eq!(
        check(c.clone()).unwrap().lb_policy,
        LbPolicy::RingHash {
            min_ring_size: 1024,
            max_ring_size: MAX_RING_SIZE
        }
    );

    let mut c = eds_cluster("c", "");
    c.lb_policy = cluster_pb::cluster::LbPolicy::LeastRequest as i32;
    assert_eq!(
        check(c.clone()).unwrap().lb_policy,
        LbPolicy::WrrLocality(Box::new(LbPolicy::LeastRequest { choice_count: 2 }))
    );
    c.lb_config = Some(cluster_pb::cluster::LbConfig::LeastRequestLbConfig(
        cluster_pb::cluster::LeastRequestLbConfig {
            choice_count: Some(1),
            ..Default::default()
        },
    ));
    check_err(c, "choice_count must be at least 2");

    let mut c = eds_cluster("c", "");
    c.lb_policy = cluster_pb::cluster::LbPolicy::Maglev as i32;
    check_err(c, "unsupported lb_policy");
}

#[test]
fn load_balancing_policy_list() {
    let ring = any(
        "envoy.extensions.load_balancing_policies.ring_hash.v3.RingHash",
        &lb_pb::ring_hash::v3::RingHash {
            minimum_ring_size: Some(5),
            ..Default::default()
        },
    );
    let unknown = any("custom.Policy", &core_pb::Locality::default());
    let typed_struct = any(
        "xds.type.v3.TypedStruct",
        &crate::pb::xds::r#type::v3::TypedStruct {
            type_url: "type.googleapis.com/custom.Policy".into(),
            value: None,
        },
    );
    let got = check(with_policies(vec![
        unknown.clone(),
        typed_struct,
        ring.clone(),
    ]))
    .unwrap();
    assert_eq!(
        got.lb_policy,
        LbPolicy::RingHash {
            min_ring_size: 5,
            max_ring_size: MAX_RING_SIZE
        }
    );

    let pf = any(
        "envoy.extensions.load_balancing_policies.pick_first.v3.PickFirst",
        &lb_pb::pick_first::v3::PickFirst {
            shuffle_address_list: true,
        },
    );
    let wrr_locality = any(
        "envoy.extensions.load_balancing_policies.wrr_locality.v3.WrrLocality",
        &lb_pb::wrr_locality::v3::WrrLocality {
            endpoint_picking_policy: Some(policy_list(vec![pf])),
        },
    );
    assert_eq!(
        check(with_policies(vec![wrr_locality])).unwrap().lb_policy,
        LbPolicy::WrrLocality(Box::new(LbPolicy::PickFirst {
            shuffle_address_list: true
        }))
    );

    let wrr = any(
        "envoy.extensions.load_balancing_policies.client_side_weighted_round_robin.v3.ClientSideWeightedRoundRobin",
        &lb_pb::client_side_weighted_round_robin::v3::ClientSideWeightedRoundRobin {
            blackout_period: Some(dur(1, 0)),
            weight_update_period: Some(dur(0, 1_000_000)),
            ..Default::default()
        },
    );
    match check(with_policies(vec![wrr])).unwrap().lb_policy {
        LbPolicy::WeightedRoundRobin(w) => {
            assert_eq!(w.blackout_period, Duration::from_secs(1));
            assert_eq!(w.weight_update_period, Duration::from_millis(100));
            assert_eq!(w.weight_expiration_period, Duration::from_secs(180));
            assert_eq!(w.error_utilization_penalty, 1.0);
            assert!(!w.enable_oob_load_report);
        }
        other => panic!("{other:?}"),
    }

    let rr = any(
        "envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin",
        &lb_pb::round_robin::v3::RoundRobin::default(),
    );
    assert_eq!(
        check(with_policies(vec![rr])).unwrap().lb_policy,
        LbPolicy::RoundRobin
    );

    check_err(with_policies(vec![unknown]), "no supported policy");
    check_err(with_policies(vec![]), "no supported policy");

    // Nesting deeper than the limit is rejected.
    let mut nested = policy_list(vec![ring]);
    for _ in 0..MAX_LB_POLICY_DEPTH {
        nested = policy_list(vec![any(
            "envoy.extensions.load_balancing_policies.wrr_locality.v3.WrrLocality",
            &lb_pb::wrr_locality::v3::WrrLocality {
                endpoint_picking_policy: Some(nested),
            },
        )]);
    }
    let mut c = eds_cluster("c", "");
    c.load_balancing_policy = Some(nested);
    check_err(c, "nests more than");
}

#[test]
fn outlier_detection() {
    let mut c = eds_cluster("c", "");
    c.outlier_detection = Some(cluster_pb::OutlierDetection {
        interval: Some(dur(1, 0)),
        max_ejection_percent: Some(50),
        enforcing_success_rate: Some(0),
        enforcing_failure_percentage: Some(20),
        failure_percentage_threshold: Some(60),
        ..Default::default()
    });
    let od = check(c).unwrap().outlier_detection.unwrap();
    assert_eq!(od.interval, Duration::from_secs(1));
    assert_eq!(od.base_ejection_time, Duration::from_secs(30));
    assert_eq!(od.max_ejection_time, Duration::from_secs(300));
    assert_eq!(od.max_ejection_percent, 50);
    assert_eq!(od.success_rate, None);
    assert_eq!(
        od.failure_percentage,
        Some(FailurePercentageEjection {
            threshold: 60,
            enforcement_percentage: 20,
            minimum_hosts: 5,
            request_volume: 50
        })
    );

    let mut c = eds_cluster("c", "");
    c.outlier_detection = Some(cluster_pb::OutlierDetection::default());
    let od = check(c).unwrap().outlier_detection.unwrap();
    assert_eq!(
        od.success_rate,
        Some(SuccessRateEjection {
            stdev_factor: 1900,
            enforcement_percentage: 100,
            minimum_hosts: 5,
            request_volume: 100
        })
    );
    assert_eq!(od.failure_percentage, None);

    let mut c = eds_cluster("c", "");
    c.outlier_detection = Some(cluster_pb::OutlierDetection {
        max_ejection_percent: Some(101),
        ..Default::default()
    });
    check_err(c, "max_ejection_percent 101 is over 100");
    let mut c = eds_cluster("c", "");
    c.outlier_detection = Some(cluster_pb::OutlierDetection {
        interval: Some(dur(-1, 0)),
        ..Default::default()
    });
    check_err(c, "interval");
}

fn tls(common: tls_pb::CommonTlsContext) -> cluster_pb::Cluster {
    upstream(tls_pb::UpstreamTlsContext {
        common_tls_context: Some(common),
        ..Default::default()
    })
}

fn upstream(u: tls_pb::UpstreamTlsContext) -> cluster_pb::Cluster {
    let mut c = eds_cluster("c", "");
    c.transport_socket = Some(core_pb::TransportSocket {
        name: "envoy.transport_sockets.tls".into(),
        config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
            UPSTREAM_TLS_TYPE,
            &u,
        ))),
    });
    c
}

// gRFC A101.
#[test]
fn upstream_tls_sni() {
    let with = |sni: &str| {
        upstream(tls_pb::UpstreamTlsContext {
            common_tls_context: Some(with_roots("roots")),
            sni: sni.into(),
            auto_host_sni: true,
            auto_sni_san_validation: true,
            ..Default::default()
        })
    };
    let t = check(with("a.example")).unwrap().upstream_tls.unwrap();
    assert_eq!(
        (t.sni.as_str(), t.auto_host_sni, t.auto_sni_san_validation),
        ("a.example", true, true)
    );
    // At most 255 characters.
    assert_eq!(
        check(with(&"a".repeat(255)))
            .unwrap()
            .upstream_tls
            .unwrap()
            .sni
            .len(),
        255
    );
    check_err(with(&"a".repeat(256)), "sni must be at most 255 characters");
    // GRPC_EXPERIMENTAL_XDS_SNI=false: ignored, even too long.
    let mut off = ctx();
    off.experiments.xds_sni = false;
    let bytes = with(&"a".repeat(256)).encode_to_vec();
    let t = decode(&bytes, &off)
        .unwrap()
        .1
        .unwrap()
        .upstream_tls
        .unwrap();
    assert_eq!(
        (t.sni.as_str(), t.auto_host_sni, t.auto_sni_san_validation),
        ("", false, false)
    );
}

fn provider(name: &str) -> tls_pb::CertificateProviderPluginInstance {
    tls_pb::CertificateProviderPluginInstance {
        instance_name: name.into(),
        certificate_name: "cert".into(),
    }
}

fn with_roots(name: &str) -> tls_pb::CommonTlsContext {
    tls_pb::CommonTlsContext {
        validation_context_type: Some(
            tls_pb::common_tls_context::ValidationContextType::ValidationContext(
                tls_pb::CertificateValidationContext {
                    ca_certificate_provider_instance: Some(provider(name)),
                    match_subject_alt_names: vec![matcher_pb::StringMatcher {
                        ignore_case: false,
                        match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(
                            "spiffe://x".into(),
                        )),
                    }],
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

#[test]
fn upstream_tls() {
    let mut common = with_roots("roots");
    common.tls_certificate_provider_instance = Some(provider("id"));
    let t = check(tls(common)).unwrap().upstream_tls.unwrap();
    assert_eq!(
        t.roots,
        RootCerts::Provider(CertificateProviderInstance {
            instance_name: "roots".into(),
            certificate_name: "cert".into()
        })
    );
    assert_eq!(t.identity.unwrap().instance_name, "id");
    assert_eq!(t.san_matchers.len(), 1);
    assert!(t.san_matchers[0].matches("spiffe://x"));

    // Combined context with the legacy provider instance field.
    let combined = tls_pb::CommonTlsContext {
        validation_context_type: Some(
            tls_pb::common_tls_context::ValidationContextType::CombinedValidationContext(
                tls_pb::common_tls_context::CombinedCertificateValidationContext {
                    default_validation_context: Some(Default::default()),
                    validation_context_certificate_provider_instance: Some(
                        tls_pb::common_tls_context::CertificateProviderInstance {
                            instance_name: "roots".into(),
                            certificate_name: String::new(),
                        },
                    ),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    };
    let t = check(tls(combined)).unwrap().upstream_tls.unwrap();
    assert!(matches!(t.roots, RootCerts::Provider(_)));
    assert_eq!(t.identity, None);

    // System roots.
    let system = tls_pb::CommonTlsContext {
        validation_context_type: Some(
            tls_pb::common_tls_context::ValidationContextType::ValidationContext(
                tls_pb::CertificateValidationContext {
                    system_root_certs: Some(Default::default()),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    };
    assert_eq!(
        check(tls(system)).unwrap().upstream_tls.unwrap().roots,
        RootCerts::System
    );
}

#[test]
fn invalid_upstream_tls() {
    check_err(tls(with_roots("missing")), "not in the bootstrap");
    check_err(
        tls(tls_pb::CommonTlsContext::default()),
        "no validation context",
    );
    check_err(
        tls(tls_pb::CommonTlsContext {
            validation_context_type: Some(
                tls_pb::common_tls_context::ValidationContextType::ValidationContext(
                    Default::default(),
                ),
            ),
            ..Default::default()
        }),
        "no root certificate provider",
    );
    let mut common = with_roots("roots");
    common.tls_certificates = vec![Default::default()];
    check_err(tls(common), "tls_certificates");
    let mut common = with_roots("roots");
    common.tls_params = Some(Default::default());
    check_err(tls(common), "tls_params");
    let mut common = with_roots("roots");
    common.tls_certificate_provider_instance = Some(provider("nope"));
    check_err(tls(common), "not in the bootstrap");

    let mut c = eds_cluster("c", "");
    c.transport_socket = Some(core_pb::TransportSocket {
        name: "raw".into(),
        config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
            "envoy.extensions.transport_sockets.raw_buffer.v3.RawBuffer",
            &core_pb::Locality::default(),
        ))),
    });
    check_err(c, "unsupported transport socket");
}

/// gRFC A86: `Http11ProxyUpstreamTransport` turns on HTTP CONNECT, and
/// its own transport socket is read as the cluster's would be.
#[test]
fn lrs_report_endpoint_metrics() {
    let mut c = eds_cluster("c", "");
    c.lrs_report_endpoint_metrics = [
        "cpu_utilization",
        "application_utilization",
        "named_metrics.queue",
        "rps_fractional",
        "unknown",
    ]
    .map(str::to_owned)
    .to_vec();
    let p = check(c.clone()).unwrap().lrs_report_endpoint_metrics;
    assert!(p.cpu_utilization() && p.application_utilization() && !p.mem_utilization());
    assert_eq!(
        p.named_metric("queue").as_deref(),
        Some("named_metrics.queue")
    );
    assert_eq!(p.named_metric("other"), None);
    // Every named metric, and memory.
    c.lrs_report_endpoint_metrics = ["named_metrics.*", "mem_utilization"]
        .map(str::to_owned)
        .to_vec();
    let p = check(c.clone()).unwrap().lrs_report_endpoint_metrics;
    assert!(p.mem_utilization() && !p.cpu_utilization());
    assert_eq!(p.named_metric("any").as_deref(), Some("named_metrics.any"));
    // Nothing by default.
    let none = check(eds_cluster("c", ""))
        .unwrap()
        .lrs_report_endpoint_metrics;
    assert_eq!(none, MetricPropagation::default());
    assert_eq!(none.named_metric("queue"), None);
    // GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION=false: the field isn't
    // read, and every named metric goes under its own name (A64).
    let mut ctx = ctx();
    ctx.experiments.orca_lrs_propagation = false;
    let (_, r) = decode(&c.encode_to_vec(), &ctx).unwrap();
    let legacy = r.unwrap().lrs_report_endpoint_metrics;
    assert!(!legacy.mem_utilization());
    assert_eq!(legacy.named_metric("queue").as_deref(), Some("queue"));
}

#[test]
fn metric_propagation_json_round_trips() {
    for p in [
        MetricPropagation::parse(&["cpu_utilization".into(), "named_metrics.q".into()]),
        MetricPropagation::parse(&["named_metrics.*".into(), "mem_utilization".into()]),
        MetricPropagation::legacy(),
        MetricPropagation::default(),
    ] {
        assert_eq!(MetricPropagation::from_json(&p.to_json()), Some(p));
    }
    assert_eq!(
        MetricPropagation::from_json(&serde_json::json!({})),
        Some(MetricPropagation::default())
    );
    for bad in [
        serde_json::json!({"cpuUtilization": 1}),
        serde_json::json!({"namedMetrics": "q"}),
        serde_json::json!({"namedMetrics": [1]}),
    ] {
        assert_eq!(MetricPropagation::from_json(&bad), None, "{bad}");
    }
}

#[test]
fn http_connect_needs_its_guard() {
    // Without GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT the wrapper is an
    // unsupported transport socket, as in C++.
    let mut c = eds_cluster("c", "");
    c.transport_socket = Some(core_pb::TransportSocket {
        name: "envoy.transport_sockets.http_11_proxy".into(),
        config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
            HTTP_11_PROXY_TYPE,
            &http_11_pb::Http11ProxyUpstreamTransport::default(),
        ))),
    });
    let (_, r) = decode(&c.encode_to_vec(), &DecodeContext::default()).unwrap();
    let err = r.unwrap_err();
    assert!(
        err.message().contains("unsupported transport socket"),
        "{err}"
    );
}

#[test]
fn http_connect_wraps_the_transport_socket() {
    fn wrapped(inner: Option<core_pb::TransportSocket>) -> cluster_pb::Cluster {
        let mut c = eds_cluster("c", "");
        c.transport_socket = Some(core_pb::TransportSocket {
            name: "envoy.transport_sockets.http_11_proxy".into(),
            config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
                HTTP_11_PROXY_TYPE,
                &http_11_pb::Http11ProxyUpstreamTransport {
                    transport_socket: inner,
                    default_proxy_address: None,
                },
            ))),
        });
        c
    }
    let plain = check(wrapped(None)).unwrap();
    assert!(plain.http_connect);
    assert_eq!(plain.upstream_tls, None);
    let secured = check(wrapped(tls(with_roots("roots")).transport_socket)).unwrap();
    assert!(secured.http_connect);
    assert!(secured.upstream_tls.is_some());
    assert!(!check(tls(with_roots("roots"))).unwrap().http_connect);
    assert!(!check(eds_cluster("c", "")).unwrap().http_connect);
    // Only TLS may be wrapped: not another wrapper, nor anything else.
    check_err(
        wrapped(wrapped(None).transport_socket),
        "unsupported transport socket",
    );
    let mut bad = wrapped(None);
    if let Some(core_pb::TransportSocket {
        config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any)),
        ..
    }) = &mut bad.transport_socket
    {
        any.value = vec![0xff];
    }
    check_err(bad, "cannot decode Http11ProxyUpstreamTransport");
}

/// gRFC A83: cluster metadata, typed values first.
#[test]
fn cluster_metadata() {
    use crate::resource::MetadataValue;
    let mut c = eds_cluster("c", "");
    c.metadata = Some(core_pb::Metadata {
        filter_metadata: [(
            "k".to_owned(),
            prost_types::Struct {
                fields: [(
                    "a".to_owned(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::BoolValue(true)),
                    },
                )]
                .into(),
            },
        )]
        .into(),
        ..Default::default()
    });
    let parsed = check(c.clone()).unwrap();
    assert_eq!(
        parsed.metadata.get("k"),
        Some(&MetadataValue::Json(serde_json::json!({"a": true})))
    );
    c.metadata = Some(core_pb::Metadata {
        typed_filter_metadata: [(
            "bad".to_owned(),
            any("envoy.config.core.v3.Address", &core_pb::Address::default()),
        )]
        .into(),
        ..Default::default()
    });
    check_err(c, "socket_address is not set");
}

#[test]
fn invalid_clusters() {
    let mut c = eds_cluster("c", "");
    c.cluster_discovery_type = None;
    check_err(c, "Static");
    let mut c = eds_cluster("c", "");
    c.cluster_discovery_type = Some(ClusterDiscoveryType::Type(DiscoveryType::StrictDns as i32));
    check_err(c, "unsupported cluster type");
    let mut c = eds_cluster("c", "");
    c.eds_cluster_config = None;
    check_err(c, "no eds_cluster_config");
    let mut c = eds_cluster("c", "");
    c.eds_cluster_config.as_mut().unwrap().eds_config = None;
    check_err(c, "eds_config");
    check_err(
        eds_cluster("xdstp://auth/envoy.config.cluster.v3.Cluster/c", ""),
        "needs a service_name",
    );
}
