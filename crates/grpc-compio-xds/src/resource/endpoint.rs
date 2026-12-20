//! EDS: endpoints of a cluster ([gRFC A27], several addresses per endpoint
//! from [gRFC A61]).
//!
//! [gRFC A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
//! [gRFC A61]: https://github.com/grpc/proposal/blob/master/A61-IPv4-IPv6-dualstack-backends.md

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};

use super::experiments::Experiments;
use super::metadata::{self, Metadata};
use super::{DecodeContext, VResult, ValidationError, bail, decode_msg, per_million};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::endpoint::v3 as endpoint_pb;

/// A validated `ClusterLoadAssignment`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClusterLoadAssignment {
    /// The resource name: the cluster, or its EDS service name.
    pub cluster_name: String,
    /// Localities by priority; index 0 is the highest priority. Every
    /// priority has at least one locality.
    pub priorities: Vec<Vec<LocalityEndpoints>>,
    /// Calls to drop on purpose, by category.
    pub drop_overloads: Vec<DropOverload>,
}

/// A locality's endpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LocalityEndpoints {
    /// Where the endpoints run.
    pub locality: LocalityId,
    /// The locality's weight; never zero.
    pub weight: u32,
    /// Its endpoints.
    pub endpoints: Vec<Endpoint>,
    /// Its metadata (gRFC A86).
    pub metadata: Metadata,
}

/// A locality.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub struct LocalityId {
    /// The region.
    pub region: String,
    /// The zone.
    pub zone: String,
    /// The sub-zone.
    pub sub_zone: String,
}

/// One endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Endpoint {
    /// Its addresses: the main one first. Never empty.
    pub addresses: Vec<SocketAddr>,
    /// Its health.
    pub health: HealthStatus,
    /// Its weight within the locality; never zero.
    pub weight: u32,
    /// Its hostname, if the server gave one.
    pub hostname: String,
    /// Its metadata (gRFC A86).
    pub metadata: Metadata,
}

/// An endpoint's health, as the management server reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum HealthStatus {
    /// Not known; treated as healthy.
    Unknown,
    /// Healthy.
    Healthy,
    /// Unhealthy.
    Unhealthy,
    /// Draining: takes no new calls.
    Draining,
    /// Health checks timed out.
    Timeout,
    /// Degraded.
    Degraded,
}

impl HealthStatus {
    /// Whether the endpoint should get calls: `Unknown` or `Healthy`.
    pub fn is_usable(self) -> bool {
        matches!(self, HealthStatus::Unknown | HealthStatus::Healthy)
    }
}

/// A drop overload: a share of calls dropped under a category.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DropOverload {
    /// The category reported with dropped calls.
    pub category: String,
    /// The share dropped, in parts per million.
    pub per_million: u32,
}

pub(crate) fn decode(
    bytes: &[u8],
    ctx: &DecodeContext,
) -> VResult<(String, VResult<ClusterLoadAssignment>)> {
    let cla: endpoint_pb::ClusterLoadAssignment = decode_msg(bytes, "ClusterLoadAssignment")?;
    let name = cla.cluster_name.clone();
    Ok((name, validate(cla, ctx)))
}

fn validate(
    cla: endpoint_pb::ClusterLoadAssignment,
    ctx: &DecodeContext,
) -> VResult<ClusterLoadAssignment> {
    let mut by_priority: Vec<Vec<LocalityEndpoints>> = Vec::new();
    let mut seen_addresses = HashSet::new();
    for (i, l) in cla.endpoints.iter().enumerate() {
        let at = |e: ValidationError| e.at(format!("endpoints[{i}]"));
        let weight = l.load_balancing_weight.unwrap_or(0);
        if weight == 0 {
            // Localities without weight are ignored.
            continue;
        }
        let locality = l
            .locality
            .as_ref()
            .map(|l| LocalityId {
                region: l.region.clone(),
                zone: l.zone.clone(),
                sub_zone: l.sub_zone.clone(),
            })
            .unwrap_or_default();
        let mut endpoints = Vec::with_capacity(l.lb_endpoints.len());
        let mut total: u64 = 0;
        for (j, e) in l.lb_endpoints.iter().enumerate() {
            let ep = validate_endpoint(e, &mut seen_addresses, &ctx.experiments)
                .map_err(|e| at(e.at(format!("lb_endpoints[{j}]"))))?;
            total += u64::from(ep.weight);
            endpoints.push(ep);
        }
        if total > u64::from(u32::MAX) {
            return Err(at(ValidationError::new(
                "endpoint weights add up to more than u32::MAX",
            )));
        }
        let p = l.priority as usize;
        if p >= by_priority.len() {
            if p > cla.endpoints.len() {
                return Err(at(ValidationError::new(format!(
                    "priority {p} leaves a gap"
                ))));
            }
            by_priority.resize_with(p + 1, Vec::new);
        }
        if by_priority[p].iter().any(|x| x.locality == locality) {
            return Err(at(ValidationError::new(format!(
                "duplicate locality {locality:?} in priority {p}"
            ))));
        }
        // C++ reads locality metadata only for HTTP CONNECT.
        let metadata = match ctx.experiments.http_connect {
            true => metadata::parse(l.metadata.as_ref(), &ctx.experiments)
                .map_err(|e| at(e.at("metadata")))?,
            false => Metadata::new(),
        };
        by_priority[p].push(LocalityEndpoints {
            locality,
            weight,
            endpoints,
            metadata,
        });
    }
    for (p, localities) in by_priority.iter().enumerate() {
        if localities.is_empty() {
            bail!("priority {p} has no localities: priorities must be contiguous");
        }
        let total: u64 = localities.iter().map(|l| u64::from(l.weight)).sum();
        if total > u64::from(u32::MAX) {
            bail!("priority {p}: locality weights add up to more than u32::MAX");
        }
    }

    let mut drop_overloads = Vec::new();
    if let Some(policy) = &cla.policy {
        for (i, d) in policy.drop_overloads.iter().enumerate() {
            let per_million = match &d.drop_percentage {
                Some(f) => per_million(f).map_err(|e| e.at(format!("drop_overloads[{i}]")))?,
                None => 0,
            };
            drop_overloads.push(DropOverload {
                category: d.category.clone(),
                per_million,
            });
        }
    }

    Ok(ClusterLoadAssignment {
        cluster_name: cla.cluster_name,
        priorities: by_priority,
        drop_overloads,
    })
}

fn validate_endpoint(
    e: &endpoint_pb::LbEndpoint,
    seen: &mut HashSet<SocketAddr>,
    experiments: &Experiments,
) -> VResult<Endpoint> {
    use endpoint_pb::lb_endpoint::HostIdentifier;
    let ep = match &e.host_identifier {
        Some(HostIdentifier::Endpoint(ep)) => ep,
        Some(HostIdentifier::EndpointName(_)) => bail!("named endpoints are not supported"),
        None => bail!("no endpoint"),
    };
    let mut addresses = vec![ip_address(ep.address.as_ref()).map_err(|e| e.at("address"))?];
    for (k, a) in ep.additional_addresses.iter().enumerate() {
        addresses.push(
            ip_address(a.address.as_ref())
                .map_err(|e| e.at(format!("additional_addresses[{k}]")))?,
        );
    }
    for a in &addresses {
        if !seen.insert(*a) {
            bail!("duplicate endpoint address {a}");
        }
    }
    let weight = e.load_balancing_weight.unwrap_or(1);
    if weight == 0 {
        bail!("load_balancing_weight is zero");
    }
    let health = match core_pb::HealthStatus::try_from(e.health_status) {
        Ok(core_pb::HealthStatus::Unknown) => HealthStatus::Unknown,
        Ok(core_pb::HealthStatus::Healthy) => HealthStatus::Healthy,
        Ok(core_pb::HealthStatus::Unhealthy) => HealthStatus::Unhealthy,
        Ok(core_pb::HealthStatus::Draining) => HealthStatus::Draining,
        Ok(core_pb::HealthStatus::Timeout) => HealthStatus::Timeout,
        Ok(core_pb::HealthStatus::Degraded) => HealthStatus::Degraded,
        Err(_) => HealthStatus::Unknown,
    };
    Ok(Endpoint {
        addresses,
        health,
        weight,
        hostname: ep.hostname.clone(),
        metadata: metadata::parse(e.metadata.as_ref(), experiments)
            .map_err(|e| e.at("metadata"))?,
    })
}

/// A socket address's host and port, without checking the host.
pub(crate) fn host_port(a: Option<&core_pb::Address>) -> VResult<(String, u16)> {
    use core_pb::address::Address;
    use core_pb::socket_address::PortSpecifier;
    let sa = match a.and_then(|a| a.address.as_ref()) {
        Some(Address::SocketAddress(sa)) => sa,
        Some(_) => bail!("not a socket address"),
        None => bail!("no address"),
    };
    let port = match sa.port_specifier {
        Some(PortSpecifier::PortValue(p)) => {
            u16::try_from(p).map_err(|_| ValidationError::new(format!("port {p} out of range")))?
        }
        Some(PortSpecifier::NamedPort(_)) => bail!("named ports are not supported"),
        None => bail!("no port"),
    };
    Ok((sa.address.clone(), port))
}

fn ip_address(a: Option<&core_pb::Address>) -> VResult<SocketAddr> {
    let (host, port) = host_port(a)?;
    let ip: IpAddr = host
        .parse()
        .map_err(|_| ValidationError::new(format!("{host:?} is not an IP address")))?;
    Ok(SocketAddr::new(ip, port))
}

#[cfg(test)]
pub(crate) mod tests {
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
                crate::resource::testutil::any(
                    "envoy.config.core.v3.Address",
                    &sock("10.9.0.1", 3128),
                ),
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
        if let Some(endpoint_pb::lb_endpoint::HostIdentifier::Endpoint(e)) =
            &mut dual.host_identifier
        {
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
}
