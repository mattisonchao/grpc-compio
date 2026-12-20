use std::time::Duration;

use super::*;
use crate::pb;

#[test]
fn type_urls_round_trip() {
    for t in ResourceType::ALL {
        assert_eq!(ResourceType::from_type_url(t.type_url()), Some(t));
    }
    assert_eq!(ResourceType::from_type_url("type.googleapis.com/x"), None);
    assert!(ResourceType::Listener.is_all_resources_required_in_sotw());
    assert!(ResourceType::Cluster.is_all_resources_required_in_sotw());
    assert!(!ResourceType::RouteConfiguration.is_all_resources_required_in_sotw());
    assert!(!ResourceType::ClusterLoadAssignment.is_all_resources_required_in_sotw());
    assert_eq!(ResourceType::Cluster.to_string(), "CDS");
}

#[test]
fn durations() {
    use testutil::dur;
    assert_eq!(duration(&dur(1, 5)).unwrap(), Duration::new(1, 5));
    assert!(duration(&dur(-1, 0)).is_err());
    assert!(duration(&dur(0, -1)).is_err());
    assert!(duration(&dur(0, 1_000_000_000)).is_err());
    assert!(duration(&dur(315_576_000_001, 0)).is_err());
}

#[test]
fn fractional_percents() {
    use pb::envoy::r#type::v3::FractionalPercent;
    let f = |numerator, denominator| {
        per_million(&FractionalPercent {
            numerator,
            denominator,
        })
    };
    assert_eq!(f(5, 0).unwrap(), 50_000);
    assert_eq!(f(5, 1).unwrap(), 500);
    assert_eq!(f(5, 2).unwrap(), 5);
    assert_eq!(f(500, 0).unwrap(), 1_000_000);
    assert_eq!(f(u32::MAX, 0).unwrap(), 1_000_000);
    assert!(f(1, 9).is_err());
}

#[test]
fn wrapped_resources_are_unwrapped() {
    let listener = pb::envoy::config::listener::v3::Listener {
        name: "l".into(),
        ..Default::default()
    };
    let inner = testutil::any("envoy.config.listener.v3.Listener", &listener);
    let wrapper = pb::envoy::service::discovery::v3::Resource {
        resource: Some(inner),
        name: "l".into(),
        ..Default::default()
    };
    let any = testutil::any("envoy.service.discovery.v3.Resource", &wrapper);
    let (name, res) = ResourceType::Listener
        .decode(&any, &DecodeContext::default())
        .unwrap();
    assert_eq!(name, "l");
    // No api_listener, so the named resource is rejected.
    assert!(res.is_err());

    let err = ResourceType::Cluster
        .decode(&any, &DecodeContext::default())
        .unwrap_err();
    assert!(err.message().contains("in a response for"), "{err}");
}

#[test]
fn resource_types_have_short_names() {
    let names: Vec<_> = ResourceType::ALL.iter().map(|t| t.to_string()).collect();
    assert_eq!(names, ["LDS", "RDS", "CDS", "EDS"]);
}

/// A `Resource` wrapper that can't be decoded, or wraps nothing, can't even
/// name its resource.
#[test]
fn broken_resource_wrappers_are_rejected() {
    let garbage = prost_types::Any {
        type_url: "type.googleapis.com/envoy.service.discovery.v3.Resource".into(),
        value: vec![0xff],
    };
    let empty = testutil::any(
        "envoy.service.discovery.v3.Resource",
        &pb::envoy::service::discovery::v3::Resource::default(),
    );
    let ctx = DecodeContext::default();
    testutil::expect_errors(vec![
        (
            "undecodable",
            ResourceType::Cluster.decode(&garbage, &ctx),
            "cannot decode Resource",
        ),
        (
            "empty",
            ResourceType::Cluster.decode(&empty, &ctx),
            "Resource has no resource",
        ),
    ]);
}

/// Both `TypedStruct` flavors name the wrapped type; a broken one is an
/// error.
#[test]
fn typed_structs_are_looked_through() {
    let udpa = testutil::any(
        "udpa.type.v1.TypedStruct",
        &pb::udpa::r#type::v1::TypedStruct {
            type_url: "type.googleapis.com/custom.Thing".into(),
            value: None,
        },
    );
    assert_eq!(
        extension_type(&udpa).unwrap(),
        ("custom.Thing".into(), None)
    );
    for flavor in ["xds.type.v3.TypedStruct", "udpa.type.v1.TypedStruct"] {
        let broken = prost_types::Any {
            type_url: format!("type.googleapis.com/{flavor}"),
            value: vec![0xff],
        };
        assert!(
            testutil::err_msg(extension_type(&broken)).contains("cannot decode TypedStruct"),
            "{flavor}"
        );
    }
}

mod clusters {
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
}

mod endpoints {
    use prost::Message;

    use super::super::endpoint::tests::{cla, lb_endpoint, locality, sock};
    use super::super::endpoint::*;
    use super::super::testutil::expect_errors;
    use super::super::{DecodeContext, VResult};
    use crate::pb::envoy::config::core::v3 as core_pb;
    use crate::pb::envoy::config::endpoint::v3 as endpoint_pb;

    fn check(c: endpoint_pb::ClusterLoadAssignment) -> VResult<ClusterLoadAssignment> {
        decode(&c.encode_to_vec(), &DecodeContext::default())
            .unwrap()
            .1
    }

    fn one(ep: endpoint_pb::LbEndpoint) -> endpoint_pb::ClusterLoadAssignment {
        cla("c", vec![locality("a", 0, 1, vec![ep])])
    }

    fn at(address: Option<core_pb::Address>) -> endpoint_pb::LbEndpoint {
        let mut ep = lb_endpoint("10.0.0.1", 1);
        if let Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(e)) = &mut ep.host_identifier
        {
            e.address = address;
        }
        ep
    }

    /// Each broken assignment is rejected with an error naming what is
    /// wrong.
    #[test]
    fn rejects_invalid_assignments() {
        let mut extra = lb_endpoint("10.0.0.1", 1);
        if let Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(e)) =
            &mut extra.host_identifier
        {
            e.additional_addresses = vec![endpoint_pb::endpoint::AdditionalAddress {
                address: Some(sock("not-an-ip", 1)),
            }];
        }
        let pipe = core_pb::Address {
            address: Some(core_pb::address::Address::Pipe(core_pb::Pipe::default())),
        };
        let named_port = core_pb::Address {
            address: Some(core_pb::address::Address::SocketAddress(
                core_pb::SocketAddress {
                    address: "10.0.0.1".into(),
                    port_specifier: Some(core_pb::socket_address::PortSpecifier::NamedPort(
                        "http".into(),
                    )),
                    ..Default::default()
                },
            )),
        };
        expect_errors(vec![
            (
                "priority past the locality count",
                check(cla(
                    "c",
                    vec![locality("a", 5, 1, vec![lb_endpoint("10.0.0.1", 1)])],
                )),
                "endpoints[0]: priority 5 leaves a gap",
            ),
            (
                "bad additional address",
                check(one(extra)),
                "additional_addresses[0]: \"not-an-ip\" is not an IP address",
            ),
            (
                "pipe address",
                check(one(at(Some(pipe)))),
                "not a socket address",
            ),
            ("no address", check(one(at(None))), "address: no address"),
            (
                "named port",
                check(one(at(Some(named_port)))),
                "named ports are not supported",
            ),
        ]);
    }

    /// Timeout, degraded and unknown health values are mapped; a drop
    /// overload without a percentage drops nothing.
    #[test]
    fn health_statuses_and_empty_drops() {
        let health = |h: i32| {
            let mut ep = lb_endpoint("10.0.0.1", 1);
            ep.health_status = h;
            check(one(ep)).unwrap().priorities[0][0].endpoints[0].health
        };
        assert_eq!(
            health(core_pb::HealthStatus::Timeout as i32),
            HealthStatus::Timeout
        );
        assert_eq!(
            health(core_pb::HealthStatus::Degraded as i32),
            HealthStatus::Degraded
        );
        assert_eq!(health(99), HealthStatus::Unknown);

        let mut c = cla("c", vec![]);
        c.policy = Some(endpoint_pb::cluster_load_assignment::Policy {
            drop_overloads: vec![endpoint_pb::cluster_load_assignment::policy::DropOverload {
                category: "none".into(),
                drop_percentage: None,
            }],
            ..Default::default()
        });
        let got = check(c).unwrap();
        assert_eq!(got.drop_overloads.len(), 1);
        assert_eq!(got.drop_overloads[0].category, "none");
        assert_eq!(got.drop_overloads[0].per_million, 0);
    }
}

mod filters {
    use std::collections::HashMap;

    use prost::Message;

    use super::super::filter::*;
    use super::super::testutil::{any, dur, expect_errors};
    use crate::pb::envoy::config::core::v3::TypedExtensionConfig;
    use crate::pb::envoy::config::route::v3::FilterConfig;
    use crate::pb::envoy::extensions::filters::http::fault::v3 as fault_pb;
    use crate::pb::envoy::extensions::filters::http::stateful_session::v3 as ss_pb;
    use crate::pb::envoy::extensions::http::stateful_session::cookie::v3 as cookie_pb;
    use crate::pb::envoy::r#type::v3::FractionalPercent;

    const SESSION_ROUTE: &str =
        "envoy.extensions.filters.http.stateful_session.v3.StatefulSessionPerRoute";
    const COOKIE_STATE: &str =
        "envoy.extensions.http.stateful_session.cookie.v3.CookieBasedSessionState";

    fn abort(error_type: Option<fault_pb::fault_abort::ErrorType>, denominator: i32) -> Vec<u8> {
        fault_pb::HttpFault {
            abort: Some(fault_pb::FaultAbort {
                percentage: Some(FractionalPercent {
                    numerator: 3,
                    denominator,
                }),
                error_type,
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec()
    }

    fn session(state: Option<prost_types::Any>) -> ss_pb::StatefulSession {
        ss_pb::StatefulSession {
            session_state: Some(TypedExtensionConfig {
                name: "state".into(),
                typed_config: state,
            }),
            ..Default::default()
        }
    }

    fn cookie_state(
        cookie: Option<crate::pb::envoy::r#type::http::v3::Cookie>,
    ) -> ss_pb::StatefulSession {
        session(Some(any(
            COOKIE_STATE,
            &cookie_pb::CookieBasedSessionState { cookie },
        )))
    }

    fn top(s: &ss_pb::StatefulSession) -> super::super::VResult<Option<HttpFilterConfig>> {
        top_level(SESSION_TYPE, Some(&s.encode_to_vec()), &Default::default())
    }

    fn one_override(any: prost_types::Any) -> super::super::VResult<FilterOverrides> {
        overrides(&HashMap::from([("f".to_owned(), any)]), &Default::default())
    }

    fn typed_struct(type_name: &str) -> prost_types::Any {
        any(
            "xds.type.v3.TypedStruct",
            &crate::pb::xds::r#type::v3::TypedStruct {
                type_url: format!("type.googleapis.com/{type_name}"),
                value: None,
            },
        )
    }

    /// A fault percentage over ten thousand keeps that denominator.
    #[test]
    fn fault_percentage_per_ten_thousand() {
        let grpc = Some(fault_pb::fault_abort::ErrorType::GrpcStatus(14));
        let Some(HttpFilterConfig::Fault(f)) =
            top_level(FAULT_TYPE, Some(&abort(grpc, 1)), &Default::default()).unwrap()
        else {
            panic!("not a fault filter");
        };
        assert_eq!(
            f.abort.unwrap().percentage,
            grpc_compio_fault::FractionalPercent::new(
                3,
                grpc_compio_fault::Denominator::TenThousand
            )
        );
    }

    /// Each broken filter config is rejected with an error naming what is
    /// wrong.
    #[test]
    fn rejects_invalid_filter_configs() {
        let grpc = Some(fault_pb::fault_abort::ErrorType::GrpcStatus(14));
        let bad_ttl = crate::pb::envoy::r#type::http::v3::Cookie {
            name: "c".into(),
            ttl: Some(dur(-1, 0)),
            ..Default::default()
        };
        expect_errors(vec![
            (
                "unknown denominator",
                top_level(FAULT_TYPE, Some(&abort(grpc, 9)), &Default::default()),
                "abort.percentage: unknown denominator 9",
            ),
            (
                "abort without error type",
                top_level(FAULT_TYPE, Some(&abort(None, 0)), &Default::default()),
                "abort has no error_type",
            ),
            (
                "session state without config",
                top(&session(None)),
                "session_state has no typed_config",
            ),
            (
                "unsupported session state",
                top(&session(Some(any("other.State", &FilterConfig::default())))),
                "unsupported session state \"other.State\"",
            ),
            (
                "cookie state without cookie",
                top(&cookie_state(None)),
                "CookieBasedSessionState has no cookie",
            ),
            (
                "negative cookie ttl",
                top(&cookie_state(Some(bad_ttl))),
                "cookie.ttl: negative duration",
            ),
            (
                "session filter in a TypedStruct",
                top_level(SESSION_TYPE, None, &Default::default()),
                "StatefulSession in a TypedStruct is not supported",
            ),
        ]);
    }

    /// Each broken per-route override is rejected with an error naming the
    /// filter and what is wrong.
    #[test]
    fn rejects_invalid_overrides() {
        expect_errors(vec![
            (
                "session override in a TypedStruct",
                one_override(typed_struct(SESSION_ROUTE)),
                "StatefulSessionPerRoute in a TypedStruct is not supported",
            ),
            (
                "session override without override",
                one_override(any(
                    SESSION_ROUTE,
                    &ss_pb::StatefulSessionPerRoute::default(),
                )),
                "StatefulSessionPerRoute has no override",
            ),
            (
                "session override disabled: false",
                one_override(any(
                    SESSION_ROUTE,
                    &ss_pb::StatefulSessionPerRoute {
                        r#override: Some(ss_pb::stateful_session_per_route::Override::Disabled(
                            false,
                        )),
                    },
                )),
                "StatefulSessionPerRoute has no override",
            ),
            (
                "required FilterConfig without config",
                one_override(any(
                    "envoy.config.route.v3.FilterConfig",
                    &FilterConfig::default(),
                )),
                "typed_per_filter_config \"f\": FilterConfig has no config",
            ),
            (
                "RBAC override in a TypedStruct",
                one_override(typed_struct(crate::server::rbac::RBAC_PER_ROUTE_TYPE)),
                "RBACPerRoute in a TypedStruct is not supported",
            ),
        ]);
    }
}

mod matchers {
    use super::super::matcher::*;
    use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;

    /// A regex shows and returns its pattern as given, without the anchors.
    #[test]
    fn regex_pattern_and_debug() {
        let re = Regex::new("a+b").unwrap();
        assert_eq!(re.pattern(), "a+b");
        assert_eq!(format!("{re:?}"), "Regex(\"a+b\")");
    }

    /// Custom string matchers are rejected.
    #[test]
    fn rejects_custom_string_matchers() {
        let m = matcher_pb::StringMatcher {
            ignore_case: false,
            match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Custom(
                Default::default(),
            )),
        };
        assert!(
            super::super::testutil::err_msg(StringMatcher::from_pb(&m))
                .contains("custom string matchers are not supported")
        );
    }
}

mod listeners {
    use prost::Message;

    use super::super::DecodeContext;
    use super::super::listener::tests::{hcm_rds, listener_pb, router};
    use super::super::listener::*;
    use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;

    /// A filter found by config discovery is skipped when optional and
    /// rejected otherwise.
    #[test]
    fn config_discovery_filters() {
        let check = |optional: bool| {
            let mut hcm = hcm_rds("r");
            hcm.http_filters.insert(
                0,
                hcm_pb::HttpFilter {
                    name: "discovered".into(),
                    config_type: Some(hcm_pb::http_filter::ConfigType::ConfigDiscovery(
                        Default::default(),
                    )),
                    is_optional: optional,
                    ..Default::default()
                },
            );
            let bytes = listener_pb("l", &hcm).encode_to_vec();
            decode(&bytes, &DecodeContext::default()).unwrap().1
        };
        let l = check(true).unwrap();
        assert_eq!(l.http_connection_manager.http_filters.len(), 1);
        assert_eq!(
            l.http_connection_manager.http_filters[0].name,
            router().name
        );
        let err = check(false).unwrap_err();
        assert!(
            err.message()
                .contains("http_filters[0] \"discovered\": config_discovery is not supported"),
            "{err}"
        );
    }
}

mod routes {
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

    fn plugin(
        extension: Option<core_pb::TypedExtensionConfig>,
    ) -> route_pb::ClusterSpecifierPlugin {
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
}
