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
    if let Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(e)) = &mut ep.host_identifier {
        e.address = address;
    }
    ep
}

/// Each broken assignment is rejected with an error naming what is
/// wrong.
#[test]
fn rejects_invalid_assignments() {
    let mut extra = lb_endpoint("10.0.0.1", 1);
    if let Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(e)) = &mut extra.host_identifier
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
