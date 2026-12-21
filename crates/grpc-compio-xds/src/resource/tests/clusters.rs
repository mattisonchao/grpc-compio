use std::time::Duration;

use prost::Message;

use super::super::cluster::tests::eds_cluster;
use super::super::cluster::*;
use super::super::endpoint::HealthStatus;
use super::super::endpoint::tests::{cla, lb_endpoint, locality};
use super::super::testutil::{any, dur, expect_errors};
use super::super::{DecodeContext, VResult};
use crate::pb::envoy::config::cluster::v3 as cluster_pb;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::endpoint::v3 as endpoint_pb;
use crate::pb::envoy::extensions::load_balancing_policies as lb_pb;
use crate::pb::envoy::extensions::transport_sockets::tls::v3 as tls_pb;
use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
use cluster_pb::cluster::{ClusterDiscoveryType, DiscoveryType};
use tls_pb::common_tls_context::ValidationContextType as Vct;

const UPSTREAM_TLS: &str = "envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext";
const AGGREGATE: &str = "envoy.extensions.clusters.aggregate.v3.ClusterConfig";
const LB: &str = "envoy.extensions.load_balancing_policies";

fn check(c: cluster_pb::Cluster) -> VResult<Cluster> {
    let ctx = DecodeContext {
        certificate_providers: ["roots".to_owned(), "id".to_owned()].into(),
        trusted_xds_server: false,
        ..Default::default()
    };
    decode(&c.encode_to_vec(), &ctx).unwrap().1
}

fn with(f: impl FnOnce(&mut cluster_pb::Cluster)) -> cluster_pb::Cluster {
    let mut c = eds_cluster("c", "");
    f(&mut c);
    c
}

fn logical_dns(ep: endpoint_pb::LbEndpoint) -> cluster_pb::Cluster {
    with(|c| {
        c.cluster_discovery_type =
            Some(ClusterDiscoveryType::Type(DiscoveryType::LogicalDns as i32));
        c.load_assignment = Some(cla("c", vec![locality("a", 0, 1, vec![ep])]));
    })
}

fn aggregate(typed_config: Option<prost_types::Any>) -> cluster_pb::Cluster {
    with(|c| {
        c.cluster_discovery_type = Some(ClusterDiscoveryType::ClusterType(
            cluster_pb::cluster::CustomClusterType {
                name: "envoy.clusters.aggregate".into(),
                typed_config,
            },
        ))
    })
}

fn policy(typed_config: Option<prost_types::Any>) -> cluster_pb::load_balancing_policy::Policy {
    cluster_pb::load_balancing_policy::Policy {
        typed_extension_config: Some(core_pb::TypedExtensionConfig {
            name: "p".into(),
            typed_config,
        }),
    }
}

fn with_policy(name: &str, m: &impl Message) -> cluster_pb::Cluster {
    with(|c| {
        c.load_balancing_policy = Some(cluster_pb::LoadBalancingPolicy {
            policies: vec![policy(Some(any(&format!("{LB}.{name}"), m)))],
        })
    })
}

fn wrr(
    f: impl FnOnce(&mut lb_pb::client_side_weighted_round_robin::v3::ClientSideWeightedRoundRobin),
) -> cluster_pb::Cluster {
    let mut w = Default::default();
    f(&mut w);
    with_policy(
        "client_side_weighted_round_robin.v3.ClientSideWeightedRoundRobin",
        &w,
    )
}

fn socket(config_type: Option<prost_types::Any>) -> cluster_pb::Cluster {
    with(|c| {
        c.transport_socket = Some(core_pb::TransportSocket {
            name: "tls".into(),
            config_type: config_type.map(core_pb::transport_socket::ConfigType::TypedConfig),
        })
    })
}

fn tls(common: Option<tls_pb::CommonTlsContext>) -> cluster_pb::Cluster {
    socket(Some(any(
        UPSTREAM_TLS,
        &tls_pb::UpstreamTlsContext {
            common_tls_context: common,
            ..Default::default()
        },
    )))
}

fn validation(vc: tls_pb::CertificateValidationContext) -> cluster_pb::Cluster {
    tls(Some(tls_pb::CommonTlsContext {
        validation_context_type: Some(Vct::ValidationContext(vc)),
        ..Default::default()
    }))
}

fn system_roots() -> tls_pb::CertificateValidationContext {
    tls_pb::CertificateValidationContext {
        system_root_certs: Some(Default::default()),
        ..Default::default()
    }
}

fn legacy_instance(name: &str) -> tls_pb::common_tls_context::CertificateProviderInstance {
    tls_pb::common_tls_context::CertificateProviderInstance {
        instance_name: name.into(),
        certificate_name: "cert".into(),
    }
}

/// Each broken cluster is rejected with an error naming what is wrong.
#[test]
fn rejects_invalid_clusters() {
    let named = endpoint_pb::LbEndpoint {
        host_identifier: Some(endpoint_pb::lb_endpoint::HostIdentifier::EndpointName(
            "n".into(),
        )),
        ..Default::default()
    };
    expect_errors(vec![
        (
            "logical DNS with a named endpoint",
            check(logical_dns(named)),
            "LOGICAL_DNS endpoint has no address",
        ),
        (
            "logical DNS with an empty host",
            check(logical_dns(lb_endpoint("", 443))),
            "LOGICAL_DNS endpoint has an empty host",
        ),
        (
            "unknown discovery type",
            check(with(|c| {
                c.cluster_discovery_type = Some(ClusterDiscoveryType::Type(99))
            })),
            "unknown cluster type 99",
        ),
        (
            "aggregate without config",
            check(aggregate(None)),
            "aggregate cluster has no typed_config",
        ),
        (
            "aggregate with another config type",
            check(aggregate(Some(any(
                "other.Config",
                &core_pb::Locality::default(),
            )))),
            "aggregate cluster config has type \"other.Config\"",
        ),
        (
            "aggregate config in a TypedStruct",
            check(aggregate(Some(any(
                "xds.type.v3.TypedStruct",
                &crate::pb::xds::r#type::v3::TypedStruct {
                    type_url: format!("type.googleapis.com/{AGGREGATE}"),
                    value: None,
                },
            )))),
            "aggregate cluster config has type",
        ),
        (
            "unknown legacy lb_policy",
            check(with(|c| c.lb_policy = 99)),
            "unknown lb_policy 99",
        ),
        (
            "policy without typed_config",
            check(with(|c| {
                c.load_balancing_policy = Some(cluster_pb::LoadBalancingPolicy {
                    policies: vec![policy(None)],
                })
            })),
            "policies[0] has no typed_config",
        ),
        (
            "ring hash with murmur hash",
            check(with_policy(
                "ring_hash.v3.RingHash",
                &lb_pb::ring_hash::v3::RingHash {
                    hash_function: 2,
                    ..Default::default()
                },
            )),
            "only XX_HASH is supported",
        ),
        (
            "least request comparing one endpoint",
            check(with_policy(
                "least_request.v3.LeastRequest",
                &lb_pb::least_request::v3::LeastRequest {
                    choice_count: Some(1),
                    ..Default::default()
                },
            )),
            "choice_count must be at least 2",
        ),
        (
            "wrr locality without a child",
            check(with_policy(
                "wrr_locality.v3.WrrLocality",
                &lb_pb::wrr_locality::v3::WrrLocality::default(),
            )),
            "no endpoint_picking_policy",
        ),
        (
            "wrr with a negative blackout period",
            check(wrr(|w| w.blackout_period = Some(dur(-1, 0)))),
            "blackout_period: negative duration",
        ),
        (
            "wrr with a negative error penalty",
            check(wrr(|w| w.error_utilization_penalty = Some(-1.0))),
            "error_utilization_penalty must not be negative",
        ),
        (
            "wrr with a NaN error penalty",
            check(wrr(|w| w.error_utilization_penalty = Some(f32::NAN))),
            "error_utilization_penalty must not be negative",
        ),
    ]);
}

/// Each broken upstream TLS config is rejected with an error naming what
/// is wrong.
#[test]
fn rejects_invalid_upstream_tls() {
    expect_errors(vec![
        (
            "no typed_config",
            check(socket(None)),
            "transport_socket: no typed_config",
        ),
        (
            "undecodable context",
            check(socket(Some(prost_types::Any {
                type_url: format!("type.googleapis.com/{UPSTREAM_TLS}"),
                value: vec![0xff],
            }))),
            "cannot decode UpstreamTlsContext",
        ),
        (
            "no common context",
            check(tls(None)),
            "UpstreamTlsContext has no common_tls_context",
        ),
        (
            "custom handshaker",
            check(tls(Some(tls_pb::CommonTlsContext {
                custom_handshaker: Some(Default::default()),
                ..Default::default()
            }))),
            "custom_handshaker is not supported",
        ),
        (
            "legacy identity provider not in the bootstrap",
            check(tls(Some(tls_pb::CommonTlsContext {
                tls_certificate_certificate_provider_instance: Some(legacy_instance("nope")),
                validation_context_type: Some(Vct::ValidationContext(system_roots())),
                ..Default::default()
            }))),
            "\"nope\" is not in the bootstrap",
        ),
        (
            "roots from SDS",
            check(tls(Some(tls_pb::CommonTlsContext {
                validation_context_type: Some(Vct::ValidationContextSdsSecretConfig(
                    Default::default(),
                )),
                ..Default::default()
            }))),
            "unsupported validation_context_type",
        ),
        (
            "SPKI pinning",
            check(validation(tls_pb::CertificateValidationContext {
                verify_certificate_spki: vec!["pin".into()],
                ..system_roots()
            })),
            "certificate pinning is not supported",
        ),
        (
            "hash pinning",
            check(validation(tls_pb::CertificateValidationContext {
                verify_certificate_hash: vec!["pin".into()],
                ..system_roots()
            })),
            "certificate pinning is not supported",
        ),
        (
            "signed certificate timestamps",
            check(validation(tls_pb::CertificateValidationContext {
                require_signed_certificate_timestamp: Some(true),
                ..system_roots()
            })),
            "require_signed_certificate_timestamp is not supported",
        ),
        (
            "CRL",
            check(validation(tls_pb::CertificateValidationContext {
                crl: Some(Default::default()),
                ..system_roots()
            })),
            "crl is not supported",
        ),
        (
            "SAN matcher without a pattern",
            check(validation(tls_pb::CertificateValidationContext {
                match_subject_alt_names: vec![matcher_pb::StringMatcher::default()],
                ..system_roots()
            })),
            "match_subject_alt_names[0]: StringMatcher has no match_pattern",
        ),
    ]);
}

/// The legacy certificate provider instance fields name the identity and
/// the roots.
#[test]
fn legacy_certificate_provider_instances() {
    let got = check(tls(Some(tls_pb::CommonTlsContext {
        tls_certificate_certificate_provider_instance: Some(legacy_instance("id")),
        validation_context_type: Some(Vct::ValidationContextCertificateProviderInstance(
            legacy_instance("roots"),
        )),
        ..Default::default()
    })))
    .unwrap()
    .upstream_tls
    .unwrap();
    let instance = |name: &str| CertificateProviderInstance {
        instance_name: name.into(),
        certificate_name: "cert".into(),
    };
    assert_eq!(got.identity, Some(instance("id")));
    assert_eq!(got.roots, RootCerts::Provider(instance("roots")));
    assert!(got.san_matchers.is_empty());
}

/// A valid least request policy keeps its choice count.
#[test]
fn least_request_policy() {
    let c = with_policy(
        "least_request.v3.LeastRequest",
        &lb_pb::least_request::v3::LeastRequest {
            choice_count: Some(3),
            ..Default::default()
        },
    );
    assert_eq!(
        check(c).unwrap().lb_policy,
        LbPolicy::LeastRequest { choice_count: 3 }
    );
}

/// A weighted round robin policy keeps the periods it sets.
#[test]
fn weighted_round_robin_settings() {
    let c = wrr(|w| {
        w.enable_oob_load_report = Some(true);
        w.oob_reporting_period = Some(dur(2, 0));
        w.weight_expiration_period = Some(dur(60, 0));
        w.weight_update_period = Some(dur(5, 0));
        w.error_utilization_penalty = Some(0.5);
    });
    let LbPolicy::WeightedRoundRobin(w) = check(c).unwrap().lb_policy else {
        panic!("not weighted round robin");
    };
    assert!(w.enable_oob_load_report);
    assert_eq!(w.oob_reporting_period, Duration::from_secs(2));
    assert_eq!(w.blackout_period, Duration::from_secs(10));
    assert_eq!(w.weight_expiration_period, Duration::from_secs(60));
    assert_eq!(w.weight_update_period, Duration::from_secs(5));
    assert_eq!(w.error_utilization_penalty, 0.5);
}

/// Unknown and healthy override statuses are kept in order, without
/// repeats.
#[test]
fn override_host_statuses_unknown_and_healthy() {
    let c = with(|c| {
        c.common_lb_config = Some(cluster_pb::cluster::CommonLbConfig {
            override_host_status: Some(core_pb::HealthStatusSet {
                statuses: vec![
                    core_pb::HealthStatus::Healthy as i32,
                    core_pb::HealthStatus::Unknown as i32,
                    core_pb::HealthStatus::Healthy as i32,
                ],
            }),
            ..Default::default()
        })
    });
    assert_eq!(
        check(c).unwrap().override_host_status,
        vec![HealthStatus::Healthy, HealthStatus::Unknown]
    );
}
