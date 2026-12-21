//! Validation of a Cluster: its kind and the host statuses it overrides.

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) fn validate(c: cluster_pb::Cluster, ctx: &DecodeContext) -> VResult<Cluster> {
    let kind = validate_kind(&c)?;
    let lb_policy = validate_lb_policy(&c).map_err(|e| e.at("lb_policy"))?;

    let mut max_concurrent_requests = DEFAULT_MAX_REQUESTS;
    if let Some(cb) = &c.circuit_breakers {
        for t in &cb.thresholds {
            if t.priority == crate::pb::envoy::config::core::v3::RoutingPriority::Default as i32 {
                max_concurrent_requests = t.max_requests.unwrap_or(DEFAULT_MAX_REQUESTS);
                break;
            }
        }
    }

    let outlier_detection = c
        .outlier_detection
        .as_ref()
        .map(validate_outlier_detection)
        .transpose()
        .map_err(|e| e.at("outlier_detection"))?;

    let (upstream_tls, http_connect) = match &c.transport_socket {
        Some(ts) => transport_socket(ts, ctx).map_err(|e| e.at("transport_socket"))?,
        None => (None, false),
    };
    let metadata =
        metadata::parse(c.metadata.as_ref(), &ctx.experiments).map_err(|e| e.at("metadata"))?;

    let lrs_to_self = match &c.lrs_server {
        None => false,
        Some(cs) => {
            use crate::pb::envoy::config::core::v3::config_source::ConfigSourceSpecifier;
            match cs.config_source_specifier {
                Some(ConfigSourceSpecifier::Self_(_)) => true,
                _ => bail!("lrs_server: only self is supported"),
            }
        }
    };

    let lrs_report_endpoint_metrics = match ctx.experiments.orca_lrs_propagation {
        true => MetricPropagation::parse(&c.lrs_report_endpoint_metrics),
        false => MetricPropagation::legacy(),
    };
    let override_host_status = override_host_status(&c)?;
    Ok(Cluster {
        name: c.name,
        kind,
        lb_policy,
        max_concurrent_requests,
        outlier_detection,
        upstream_tls,
        http_connect,
        metadata,
        lrs_to_self,
        lrs_report_endpoint_metrics,
        override_host_status,
    })
}

pub(super) fn override_host_status(c: &cluster_pb::Cluster) -> VResult<Vec<HealthStatus>> {
    use crate::pb::envoy::config::core::v3::HealthStatus as H;
    let Some(set) = c
        .common_lb_config
        .as_ref()
        .and_then(|l| l.override_host_status.as_ref())
    else {
        return Ok(vec![HealthStatus::Unknown, HealthStatus::Healthy]);
    };
    let mut out = Vec::new();
    for s in &set.statuses {
        let h = match H::try_from(*s) {
            Ok(H::Unknown) => HealthStatus::Unknown,
            Ok(H::Healthy) => HealthStatus::Healthy,
            Ok(H::Draining) => HealthStatus::Draining,
            // Other statuses never take calls from a session.
            Ok(_) => continue,
            Err(_) => bail!("override_host_status: unknown health status {s}"),
        };
        if !out.contains(&h) {
            out.push(h);
        }
    }
    Ok(out)
}

pub(super) fn validate_kind(c: &cluster_pb::Cluster) -> VResult<ClusterKind> {
    use cluster_pb::cluster::{ClusterDiscoveryType, DiscoveryType};
    match &c.cluster_discovery_type {
        Some(ClusterDiscoveryType::Type(t)) => match DiscoveryType::try_from(*t) {
            Ok(DiscoveryType::Eds) => {
                let eds = c
                    .eds_cluster_config
                    .as_ref()
                    .ok_or_else(|| ValidationError::new("EDS cluster has no eds_cluster_config"))?;
                check_config_source(eds.eds_config.as_ref()).map_err(|e| e.at("eds_config"))?;
                let service_name = (!eds.service_name.is_empty()).then(|| eds.service_name.clone());
                if service_name.is_none() && c.name.starts_with("xdstp:") {
                    bail!("an xdstp: EDS cluster needs a service_name");
                }
                Ok(ClusterKind::Eds { service_name })
            }
            Ok(DiscoveryType::LogicalDns) => {
                let la = c.load_assignment.as_ref().ok_or_else(|| {
                    ValidationError::new("LOGICAL_DNS cluster has no load_assignment")
                })?;
                let [locality] = la.endpoints.as_slice() else {
                    bail!("LOGICAL_DNS cluster needs exactly one locality");
                };
                let [ep] = locality.lb_endpoints.as_slice() else {
                    bail!("LOGICAL_DNS cluster needs exactly one endpoint");
                };
                use crate::pb::envoy::config::endpoint::v3::lb_endpoint::HostIdentifier;
                let addr = match &ep.host_identifier {
                    Some(HostIdentifier::Endpoint(e)) => e.address.as_ref(),
                    _ => bail!("LOGICAL_DNS endpoint has no address"),
                };
                let (host, port) = host_port(addr).map_err(|e| e.at("LOGICAL_DNS endpoint"))?;
                if host.is_empty() {
                    bail!("LOGICAL_DNS endpoint has an empty host");
                }
                Ok(ClusterKind::LogicalDns { host, port })
            }
            Ok(other) => bail!("unsupported cluster type {other:?}"),
            Err(_) => bail!("unknown cluster type {t}"),
        },
        Some(ClusterDiscoveryType::ClusterType(ct)) => {
            if ct.name != AGGREGATE_CLUSTER_NAME {
                bail!("unsupported custom cluster type {:?}", ct.name);
            }
            let any = ct
                .typed_config
                .as_ref()
                .ok_or_else(|| ValidationError::new("aggregate cluster has no typed_config"))?;
            let (tn, bytes) = extension_type(any)?;
            let Some(bytes) = bytes.filter(|_| tn == AGGREGATE_CONFIG_TYPE) else {
                bail!("aggregate cluster config has type {tn:?}");
            };
            let cfg: crate::pb::envoy::extensions::clusters::aggregate::v3::ClusterConfig =
                decode_msg(bytes, "aggregate ClusterConfig")?;
            if cfg.clusters.is_empty() {
                bail!("aggregate cluster lists no clusters");
            }
            Ok(ClusterKind::Aggregate {
                clusters: cfg.clusters,
            })
        }
        // The default type is STATIC, which gRPC does not support.
        None => bail!("unsupported cluster type Static"),
    }
}
