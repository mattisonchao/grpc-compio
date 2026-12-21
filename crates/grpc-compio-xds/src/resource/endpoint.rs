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
pub(crate) mod tests;
