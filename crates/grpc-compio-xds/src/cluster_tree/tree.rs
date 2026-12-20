use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::rc::Rc;

use serde_json::{Value, json};

use super::{lb_policy_json, outlier_json};
use crate::resource::cluster::{LbPolicy, OutlierDetection, UpstreamTls};
use crate::resource::endpoint::{DropOverload, HealthStatus, LocalityId};

/// One priority of the tree.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct PriorityChild {
    /// The stable child name, `<cluster>[child<n>]`.
    pub name: String,
    /// The leaf cluster it comes from.
    pub cluster: String,
    /// The EDS resource name, when it differs from the cluster's.
    pub eds_service_name: Option<String>,
    /// Calls to drop on purpose.
    pub drop_overloads: Vec<DropOverload>,
    /// The cluster's limit on calls in flight.
    pub max_concurrent_requests: u32,
    /// Whether load is reported to the management server.
    pub lrs_to_self: bool,
    /// The ORCA metrics load reports carry (gRFC A85).
    pub lrs_report_endpoint_metrics: crate::resource::cluster::MetricPropagation,
    /// TLS to the endpoints.
    pub upstream_tls: Option<UpstreamTls>,
    /// The endpoint-picking policy.
    pub lb_policy: LbPolicy,
    /// Outlier detection.
    pub outlier_detection: Option<OutlierDetection>,
    /// The health statuses stateful sessions may still use.
    pub override_host_status: Vec<HealthStatus>,
    /// DNS clusters re-resolve on failure; EDS clusters don't.
    pub ignore_reresolution_requests: bool,
    /// The localities and their weights.
    pub localities: Vec<(LocalityId, u32)>,
    /// The cluster's CSM telemetry labels (`service_name`,
    /// `service_namespace`).
    pub telemetry_labels: BTreeMap<String, String>,
}

/// An endpoint of the tree.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TreeEndpoint {
    /// Its addresses.
    pub addresses: Vec<SocketAddr>,
    /// The locality weight times the endpoint weight (for ring hash).
    pub weight: u32,
    /// The path: the priority child name. (wrr_locality adds the
    /// locality from [`locality`](Self::locality).)
    pub path: Vec<Rc<str>>,
    /// The locality name ([`locality_name`]) and weight.
    pub locality: (Rc<str>, u32),
    /// Its health.
    pub health: HealthStatus,
    /// Its hostname from EDS, if any.
    pub hostname: String,
    /// The HTTP proxy to reach it through, from its metadata or its
    /// locality's when its cluster uses HTTP CONNECT (gRFC A86).
    pub proxy: Option<SocketAddr>,
}

/// The tree of one cluster.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ClusterTree {
    /// The priorities, highest first.
    pub priorities: Vec<PriorityChild>,
    /// The usable endpoints of every priority.
    pub endpoints: Vec<TreeEndpoint>,
}

/// The name of a locality in hierarchical paths and `weighted_target`
/// children: its JSON form.
pub fn locality_name(l: &LocalityId) -> String {
    json!({"region": l.region, "zone": l.zone, "subZone": l.sub_zone}).to_string()
}

pub(super) struct TreeEndpointSrc {
    pub(super) addresses: Vec<SocketAddr>,
    pub(super) weight: u32,
    pub(super) health: HealthStatus,
    pub(super) hostname: String,
    pub(super) proxy: Option<SocketAddr>,
}

impl ClusterTree {
    /// The tree as a `loadBalancingConfig` entry, with gRPC's policy names:
    /// `priority_experimental` over (`outlier_detection_experimental` over)
    /// `xds_cluster_impl_experimental` over the endpoint policy.
    pub fn to_json(&self) -> Value {
        let mut children = serde_json::Map::new();
        for p in &self.priorities {
            let mut drops = Vec::new();
            for d in &p.drop_overloads {
                drops.push(json!({"category": d.category, "requestsPerMillion": d.per_million}));
            }
            let mut imp = json!({
                "cluster": p.cluster,
                "maxConcurrentRequests": p.max_concurrent_requests,
                "dropCategories": drops,
                "childPolicy": [{"xds_override_host_experimental": {
                    "overrideHostStatus": p.override_host_status.iter().map(|s| crate::lb::status_json(*s)).collect::<Vec<_>>(),
                    "childPolicy": [lb_policy_json(&p.lb_policy)],
                }}],
            });
            if let Some(s) = &p.eds_service_name {
                imp["edsServiceName"] = json!(s);
            }
            if p.lrs_to_self {
                imp["lrsLoadReportingServer"] = json!({});
                imp["lrsBackendMetricPropagation"] = p.lrs_report_endpoint_metrics.to_json();
            }
            if !p.telemetry_labels.is_empty() {
                imp["telemetryLabels"] = json!(p.telemetry_labels);
            }
            let mut config = json!({"xds_cluster_impl_experimental": imp});
            if let Some(od) = &p.outlier_detection {
                config = json!({"outlier_detection_experimental": outlier_json(od, config)});
            }
            children.insert(
                p.name.clone(),
                json!({
                    "config": [config],
                    "ignoreReresolutionRequests": p.ignore_reresolution_requests,
                }),
            );
        }
        let names: Vec<&str> = self.priorities.iter().map(|p| p.name.as_str()).collect();
        json!({"priority_experimental": {"children": children, "priorities": names}})
    }
}
