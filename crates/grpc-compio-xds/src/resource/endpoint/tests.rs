use super::*;
use crate::pb::envoy::r#type::v3 as type_pb;

pub(crate) fn sock(ip: &str, port: u32) -> core_pb::Address {
    core_pb::Address {
        address: Some(core_pb::address::Address::SocketAddress(
            core_pb::SocketAddress {
                address: ip.into(),
                port_specifier: Some(core_pb::socket_address::PortSpecifier::PortValue(port)),
                ..Default::default()
            },
        )),
    }
}

pub(crate) fn lb_endpoint(ip: &str, port: u32) -> endpoint_pb::LbEndpoint {
    endpoint_pb::LbEndpoint {
        host_identifier: Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(
            endpoint_pb::Endpoint {
                address: Some(sock(ip, port)),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

pub(crate) fn locality(
    zone: &str,
    priority: u32,
    weight: u32,
    endpoints: Vec<endpoint_pb::LbEndpoint>,
) -> endpoint_pb::LocalityLbEndpoints {
    endpoint_pb::LocalityLbEndpoints {
        locality: Some(core_pb::Locality {
            region: "r".into(),
            zone: zone.into(),
            sub_zone: String::new(),
        }),
        lb_endpoints: endpoints,
        load_balancing_weight: Some(weight),
        priority,
        ..Default::default()
    }
}

pub(crate) fn cla(
    name: &str,
    localities: Vec<endpoint_pb::LocalityLbEndpoints>,
) -> endpoint_pb::ClusterLoadAssignment {
    endpoint_pb::ClusterLoadAssignment {
        cluster_name: name.into(),
        endpoints: localities,
        ..Default::default()
    }
}

fn check(c: endpoint_pb::ClusterLoadAssignment) -> VResult<ClusterLoadAssignment> {
    let bytes = prost::Message::encode_to_vec(&c);
    let ctx = DecodeContext {
        experiments: Experiments::all(),
        ..DecodeContext::default()
    };
    let (name, r) = decode(&bytes, &ctx).unwrap();
    assert_eq!(name, c.cluster_name);
    r
}

fn check_err(c: endpoint_pb::ClusterLoadAssignment, want: &str) {
    let err = check(c).unwrap_err();
    assert!(err.message().contains(want), "got {err}, want {want:?}");
}

#[test]
fn locality_metadata_and_addresses_need_http_connect() {
    // Without GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT, C++ reads no locality
    // metadata, and `Address` isn't a registered type.
    let address = || core_pb::Metadata {
        typed_filter_metadata: [(
            "proxy".to_owned(),
            crate::resource::testutil::any("envoy.config.core.v3.Address", &sock("10.9.0.1", 3128)),
        )]
        .into(),
        ..Default::default()
    };
    let mut e = lb_endpoint("10.0.0.1", 1);
    e.metadata = Some(address());
    let mut l = locality("a", 0, 1, vec![e]);
    l.metadata = Some(address());
    let bytes = prost::Message::encode_to_vec(&cla("c", vec![l]));
    let (_, r) = decode(&bytes, &DecodeContext::default()).unwrap();
    let parsed = r.unwrap();
    assert!(parsed.priorities[0][0].metadata.is_empty());
    assert!(parsed.priorities[0][0].endpoints[0].metadata.is_empty());
}

/// gRFC A86: endpoints and localities carry their metadata.
#[test]
fn endpoint_and_locality_metadata() {
    use crate::resource::MetadataValue;
    let address = |addr: core_pb::Address| core_pb::Metadata {
        typed_filter_metadata: [(
            "proxy".to_owned(),
            crate::resource::testutil::any("envoy.config.core.v3.Address", &addr),
        )]
        .into(),
        ..Default::default()
    };
    let mut e = lb_endpoint("10.0.0.1", 1);
    e.metadata = Some(address(sock("10.9.0.1", 3128)));
    let mut l = locality("a", 0, 1, vec![e]);
    l.metadata = Some(address(sock("10.9.0.2", 3128)));
    let parsed = check(cla("c", vec![l.clone()])).unwrap();
    let locality = &parsed.priorities[0][0];
    assert_eq!(
        locality.metadata.get("proxy"),
        Some(&MetadataValue::Address("10.9.0.2:3128".parse().unwrap()))
    );
    assert_eq!(
        locality.endpoints[0].metadata.get("proxy"),
        Some(&MetadataValue::Address("10.9.0.1:3128".parse().unwrap()))
    );
    // An invalid value of a registered type is refused, where it is.
    let mut bad = l.clone();
    bad.metadata = Some(address(core_pb::Address::default()));
    check_err(cla("c", vec![bad]), "socket_address is not set");
    let mut bad = l;
    bad.lb_endpoints[0].metadata = Some(address(core_pb::Address::default()));
    check_err(cla("c", vec![bad]), "socket_address is not set");
}

#[test]
fn priorities_localities_and_endpoints() {
    let mut healthy = lb_endpoint("10.0.0.1", 80);
    healthy.health_status = core_pb::HealthStatus::Healthy as i32;
    healthy.load_balancing_weight = Some(5);
    let mut draining = lb_endpoint("10.0.0.2", 80);
    draining.health_status = core_pb::HealthStatus::Draining as i32;
    let mut dual = lb_endpoint("10.0.0.3", 80);
    if let Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(e)) = &mut dual.host_identifier {
        e.additional_addresses = vec![endpoint_pb::endpoint::AdditionalAddress {
            address: Some(sock("::1", 81)),
        }];
        e.hostname = "host-3".into();
    }
    let mut c = cla(
        "c",
        vec![
            locality("b", 1, 3, vec![lb_endpoint("10.0.1.1", 90)]),
            locality("a", 0, 2, vec![healthy, draining]),
            locality("ignored", 0, 0, vec![lb_endpoint("10.9.9.9", 1)]),
            locality("c", 0, 4, vec![dual]),
        ],
    );
    c.policy = Some(endpoint_pb::cluster_load_assignment::Policy {
        drop_overloads: vec![
            endpoint_pb::cluster_load_assignment::policy::DropOverload {
                category: "lb".into(),
                drop_percentage: Some(type_pb::FractionalPercent {
                    numerator: 5,
                    denominator: 0,
                }),
            },
            endpoint_pb::cluster_load_assignment::policy::DropOverload {
                category: "throttle".into(),
                drop_percentage: Some(type_pb::FractionalPercent {
                    numerator: 25,
                    denominator: 2,
                }),
            },
        ],
        ..Default::default()
    });
    let got = check(c).unwrap();
    assert_eq!(got.cluster_name, "c");
    assert_eq!(got.priorities.len(), 2);
    let p0 = &got.priorities[0];
    assert_eq!(p0.len(), 2);
    assert_eq!(p0[0].locality.zone, "a");
    assert_eq!(p0[0].weight, 2);
    assert_eq!(p0[0].endpoints[0].weight, 5);
    assert_eq!(p0[0].endpoints[0].health, HealthStatus::Healthy);
    assert!(p0[0].endpoints[0].health.is_usable());
    assert_eq!(p0[0].endpoints[1].weight, 1);
    assert_eq!(p0[0].endpoints[1].health, HealthStatus::Draining);
    assert!(!p0[0].endpoints[1].health.is_usable());
    assert_eq!(
        p0[1].endpoints[0].addresses,
        vec![
            "10.0.0.3:80".parse::<SocketAddr>().unwrap(),
            "[::1]:81".parse().unwrap()
        ]
    );
    assert_eq!(p0[1].endpoints[0].hostname, "host-3");
    assert_eq!(got.priorities[1][0].locality.zone, "b");
    assert_eq!(
        got.drop_overloads,
        vec![
            DropOverload {
                category: "lb".into(),
                per_million: 50_000
            },
            DropOverload {
                category: "throttle".into(),
                per_million: 25
            },
        ]
    );
}

#[test]
fn empty_assignment_is_valid() {
    let got = check(cla("c", vec![])).unwrap();
    assert!(got.priorities.is_empty());
}

#[test]
fn invalid_assignments() {
    check_err(
        cla(
            "c",
            vec![locality("a", 1, 1, vec![lb_endpoint("10.0.0.1", 1)])],
        ),
        "priority 0 has no localities",
    );
    check_err(
        cla(
            "c",
            vec![
                locality("a", 0, 1, vec![lb_endpoint("10.0.0.1", 1)]),
                locality("a", 0, 1, vec![lb_endpoint("10.0.0.2", 1)]),
            ],
        ),
        "duplicate locality",
    );
    check_err(
        cla(
            "c",
            vec![
                locality("a", 0, 1, vec![lb_endpoint("10.0.0.1", 1)]),
                locality("b", 0, 1, vec![lb_endpoint("10.0.0.1", 1)]),
            ],
        ),
        "duplicate endpoint address",
    );
    check_err(
        cla(
            "c",
            vec![
                locality("a", 0, u32::MAX, vec![]),
                locality("b", 0, 1, vec![]),
            ],
        ),
        "locality weights add up",
    );
    let mut heavy = lb_endpoint("10.0.0.1", 1);
    heavy.load_balancing_weight = Some(u32::MAX);
    check_err(
        cla(
            "c",
            vec![locality("a", 0, 1, vec![heavy, lb_endpoint("10.0.0.2", 1)])],
        ),
        "endpoint weights add up",
    );
    let mut zero = lb_endpoint("10.0.0.1", 1);
    zero.load_balancing_weight = Some(0);
    check_err(
        cla("c", vec![locality("a", 0, 1, vec![zero])]),
        "load_balancing_weight is zero",
    );
    check_err(
        cla(
            "c",
            vec![locality("a", 0, 1, vec![lb_endpoint("example.com", 1)])],
        ),
        "is not an IP address",
    );
    check_err(
        cla(
            "c",
            vec![locality("a", 0, 1, vec![lb_endpoint("10.0.0.1", 70000)])],
        ),
        "out of range",
    );
    let named = endpoint_pb::LbEndpoint {
        host_identifier: Some(endpoint_pb::lb_endpoint::HostIdentifier::EndpointName(
            "n".into(),
        )),
        ..Default::default()
    };
    check_err(
        cla("c", vec![locality("a", 0, 1, vec![named])]),
        "named endpoints",
    );
    check_err(
        cla(
            "c",
            vec![locality(
                "a",
                0,
                1,
                vec![endpoint_pb::LbEndpoint::default()],
            )],
        ),
        "no endpoint",
    );
    let mut no_port = lb_endpoint("10.0.0.1", 1);
    if let Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(e)) =
        &mut no_port.host_identifier
        && let Some(core_pb::address::Address::SocketAddress(sa)) =
            e.address.as_mut().and_then(|a| a.address.as_mut())
    {
        sa.port_specifier = None;
    }
    check_err(
        cla("c", vec![locality("a", 0, 1, vec![no_port])]),
        "no port",
    );
    assert!(decode(&[0xff], &DecodeContext::default()).is_err());
}
