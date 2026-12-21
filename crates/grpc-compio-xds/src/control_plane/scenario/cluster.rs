//! Clusters and their endpoints.

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) fn socket(addr: &str) -> Result<core_pb::Address, ScenarioError> {
    let (host, port) = addr
        .rsplit_once(':')
        .ok_or_else(|| err(format!("{addr:?} is not host:port")))?;
    let port: u32 = port
        .parse()
        .map_err(|_| err(format!("{addr:?} has a bad port")))?;
    Ok(core_pb::Address {
        address: Some(core_pb::address::Address::SocketAddress(
            core_pb::SocketAddress {
                address: host.trim_start_matches('[').trim_end_matches(']').into(),
                port_specifier: Some(core_pb::socket_address::PortSpecifier::PortValue(port)),
                ..Default::default()
            },
        )),
    })
}

/// An endpoint at `addr`, and at `more` too (`additional_addresses`, gRFC
/// A61), with `hostname` (gRFC A81; empty for none).
pub(super) fn lb_endpoint(
    addr: &str,
    more: &[&str],
    hostname: &str,
) -> Result<endpoint_pb::LbEndpoint, ScenarioError> {
    let additional_addresses = more
        .iter()
        .map(|a| {
            Ok(endpoint_pb::endpoint::AdditionalAddress {
                address: Some(socket(a)?),
            })
        })
        .collect::<Result<_, ScenarioError>>()?;
    Ok(endpoint_pb::LbEndpoint {
        host_identifier: Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(
            endpoint_pb::Endpoint {
                address: Some(socket(addr)?),
                hostname: hostname.into(),
                additional_addresses,
                ..Default::default()
            },
        )),
        ..Default::default()
    })
}

pub(super) fn addresses(v: &Value) -> Result<Vec<endpoint_pb::LbEndpoint>, ScenarioError> {
    list(v, "addresses")?
        .iter()
        .map(|a| match a {
            Value::String(a) => lb_endpoint(a, &[], ""),
            Value::Array(list) => {
                let list: Option<Vec<&str>> = list.iter().map(Value::as_str).collect();
                match list.as_deref() {
                    Some([first, more @ ..]) => lb_endpoint(first, more, ""),
                    _ => Err(err("an address is a string, or a list of an endpoint's addresses")),
                }
            }
            Value::Object(_) => lb_endpoint(
                str_of(a, "address", "an endpoint")?,
                &[],
                a.get("hostname").and_then(Value::as_str).unwrap_or(""),
            ),
            _ => Err(err(
                "an address is a string, a list of an endpoint's addresses, or {\"address\", \"hostname\"}",
            )),
        })
        .collect()
}

pub(super) fn cluster(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
    use cluster_pb::cluster::{ClusterDiscoveryType, DiscoveryType, LbPolicy};
    let name = str_of(v, "name", "a cluster")?;
    let mut c = cluster_pb::Cluster {
        name: name.into(),
        ..Default::default()
    };
    if let Some(children) = v.get("aggregate") {
        let clusters = children
            .as_array()
            .ok_or_else(|| err("aggregate must be an array"))?
            .iter()
            .filter_map(|s| s.as_str().map(str::to_owned))
            .collect();
        c.cluster_discovery_type = Some(ClusterDiscoveryType::ClusterType(
            cluster_pb::cluster::CustomClusterType {
                name: "envoy.clusters.aggregate".into(),
                typed_config: Some(any(
                    "envoy.extensions.clusters.aggregate.v3.ClusterConfig",
                    &crate::pb::envoy::extensions::clusters::aggregate::v3::ClusterConfig {
                        clusters,
                    },
                )),
            },
        ));
    } else if let Some(hp) = v.get("dns").and_then(Value::as_str) {
        c.cluster_discovery_type =
            Some(ClusterDiscoveryType::Type(DiscoveryType::LogicalDns as i32));
        c.load_assignment = Some(endpoint_pb::ClusterLoadAssignment {
            cluster_name: name.into(),
            endpoints: vec![endpoint_pb::LocalityLbEndpoints {
                lb_endpoints: vec![lb_endpoint(hp, &[], "")?],
                load_balancing_weight: Some(1),
                ..Default::default()
            }],
            ..Default::default()
        });
    } else {
        c.cluster_discovery_type = Some(ClusterDiscoveryType::Type(DiscoveryType::Eds as i32));
        c.eds_cluster_config = Some(cluster_pb::cluster::EdsClusterConfig {
            eds_config: Some(ads()),
            service_name: v
                .get("eds_service_name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .into(),
            ..Default::default()
        });
    }
    c.lb_policy = match v
        .get("lb_policy")
        .and_then(Value::as_str)
        .unwrap_or("round_robin")
    {
        "round_robin" => LbPolicy::RoundRobin,
        "ring_hash" => LbPolicy::RingHash,
        "least_request" => LbPolicy::LeastRequest,
        other => return Err(err(format!("unknown lb_policy {other:?}"))),
    } as i32;
    if let Some(m) = v.get("max_requests").and_then(Value::as_u64) {
        c.circuit_breakers = Some(cluster_pb::CircuitBreakers {
            thresholds: vec![cluster_pb::circuit_breakers::Thresholds {
                max_requests: Some(m as u32),
                ..Default::default()
            }],
            ..Default::default()
        });
    }
    if let Some(t) = v.get("tls") {
        let ctx = tls_pb::UpstreamTlsContext {
            common_tls_context: Some(common_tls(t)),
            ..Default::default()
        };
        c.transport_socket = Some(tls_socket(any(
            "envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext",
            &ctx,
        )));
    }
    if v.get("lrs").and_then(Value::as_bool) == Some(true) {
        c.lrs_server = Some(core_pb::ConfigSource {
            config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Self_(
                Default::default(),
            )),
            ..Default::default()
        });
    }
    Ok((name.into(), any("envoy.config.cluster.v3.Cluster", &c)))
}

pub(super) fn endpoints(v: &Value) -> Result<(String, prost_types::Any), ScenarioError> {
    let name = str_of(v, "name", "endpoints")?;
    let mut localities = Vec::new();
    if v.get("addresses").is_some() {
        localities.push(endpoint_pb::LocalityLbEndpoints {
            locality: Some(core_pb::Locality::default()),
            lb_endpoints: addresses(v)?,
            load_balancing_weight: Some(1),
            ..Default::default()
        });
    }
    for l in list(v, "localities")? {
        localities.push(endpoint_pb::LocalityLbEndpoints {
            locality: Some(core_pb::Locality {
                region: l.get("region").and_then(Value::as_str).unwrap_or_default().into(),
                zone: l.get("zone").and_then(Value::as_str).unwrap_or_default().into(),
                sub_zone: String::new(),
            }),
            lb_endpoints: addresses(l)?,
            load_balancing_weight: Some(l.get("weight").and_then(Value::as_u64).unwrap_or(1) as u32),
            priority: l.get("priority").and_then(Value::as_u64).unwrap_or(0) as u32,
            ..Default::default()
        });
    }
    let drop_overloads = list(v, "drops")?
        .iter()
        .map(|d| {
            Ok(endpoint_pb::cluster_load_assignment::policy::DropOverload {
                category: str_of(d, "category", "a drop")?.into(),
                drop_percentage: Some(type_pb::FractionalPercent {
                    numerator: d.get("per_million").and_then(Value::as_u64).unwrap_or(0) as u32,
                    denominator: type_pb::fractional_percent::DenominatorType::Million as i32,
                }),
            })
        })
        .collect::<Result<Vec<_>, ScenarioError>>()?;
    let cla = endpoint_pb::ClusterLoadAssignment {
        cluster_name: name.into(),
        endpoints: localities,
        policy: (!drop_overloads.is_empty()).then(|| {
            endpoint_pb::cluster_load_assignment::Policy {
                drop_overloads,
                ..Default::default()
            }
        }),
        ..Default::default()
    };
    Ok((
        name.into(),
        any("envoy.config.endpoint.v3.ClusterLoadAssignment", &cla),
    ))
}
