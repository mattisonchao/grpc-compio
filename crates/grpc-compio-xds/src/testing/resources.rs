//! Resources for the fake management server to serve.

#[allow(clippy::wildcard_imports)]
use super::*;

pub(crate) fn listener(name: &str, route: &str) -> prost_types::Any {
    any(
        "envoy.config.listener.v3.Listener",
        &listener_pb(name, &hcm_rds(route)),
    )
}

pub(crate) fn bad_listener(name: &str) -> prost_types::Any {
    any(
        "envoy.config.listener.v3.Listener",
        &crate::pb::envoy::config::listener::v3::Listener {
            name: name.into(),
            ..Default::default()
        },
    )
}

pub(crate) fn cluster(name: &str) -> prost_types::Any {
    any("envoy.config.cluster.v3.Cluster", &eds_cluster(name, ""))
}

/// A route configuration with one virtual host for every domain, sending
/// `prefix` to `cluster` for each `(prefix, cluster)`.
pub(crate) fn route_config(name: &str, routes: &[(&str, &str)]) -> prost_types::Any {
    use crate::pb::envoy::config::route::v3 as r;
    let routes = routes
        .iter()
        .map(|(prefix, cluster)| r::Route {
            r#match: Some(r::RouteMatch {
                path_specifier: Some(r::route_match::PathSpecifier::Prefix((*prefix).into())),
                ..Default::default()
            }),
            action: Some(r::route::Action::Route(r::RouteAction {
                cluster_specifier: Some(r::route_action::ClusterSpecifier::Cluster(
                    (*cluster).into(),
                )),
                ..Default::default()
            })),
            ..Default::default()
        })
        .collect();
    any(
        "envoy.config.route.v3.RouteConfiguration",
        &r::RouteConfiguration {
            name: name.into(),
            virtual_hosts: vec![r::VirtualHost {
                name: "vh".into(),
                domains: vec!["*".into()],
                routes,
                ..Default::default()
            }],
            ..Default::default()
        },
    )
}

/// An aggregate cluster over `children`.
pub(crate) fn aggregate_cluster(name: &str, children: &[&str]) -> prost_types::Any {
    use crate::pb::envoy::config::cluster::v3 as c;
    any(
        "envoy.config.cluster.v3.Cluster",
        &c::Cluster {
            name: name.into(),
            cluster_discovery_type: Some(c::cluster::ClusterDiscoveryType::ClusterType(
                c::cluster::CustomClusterType {
                    name: "envoy.clusters.aggregate".into(),
                    typed_config: Some(any(
                        "envoy.extensions.clusters.aggregate.v3.ClusterConfig",
                        &crate::pb::envoy::extensions::clusters::aggregate::v3::ClusterConfig {
                            clusters: children.iter().map(|s| s.to_string()).collect(),
                        },
                    )),
                },
            )),
            ..Default::default()
        },
    )
}

/// Endpoints of one locality at priority 0.
pub(crate) fn endpoints(name: &str, addrs: &[&str]) -> prost_types::Any {
    use crate::resource::endpoint::tests::{cla, lb_endpoint, locality};
    let eps = addrs
        .iter()
        .map(|a| {
            let sa: SocketAddr = a.parse().unwrap();
            lb_endpoint(&sa.ip().to_string(), u32::from(sa.port()))
        })
        .collect();
    any(
        "envoy.config.endpoint.v3.ClusterLoadAssignment",
        &cla(name, vec![locality("z", 0, 1, eps)]),
    )
}

/// A LOGICAL_DNS cluster for `host:port`.
pub(crate) fn dns_cluster(name: &str, host: &str, port: u32) -> prost_types::Any {
    use crate::pb::envoy::config::cluster::v3 as c;
    use crate::resource::endpoint::tests::{cla, lb_endpoint, locality};
    let mut cl = eds_cluster(name, "");
    cl.cluster_discovery_type = Some(c::cluster::ClusterDiscoveryType::Type(
        c::cluster::DiscoveryType::LogicalDns as i32,
    ));
    cl.eds_cluster_config = None;
    cl.load_assignment = Some(cla(
        name,
        vec![locality("z", 0, 1, vec![lb_endpoint(host, port)])],
    ));
    any("envoy.config.cluster.v3.Cluster", &cl)
}
