//! What the `cds` policy builds for one cluster: a priority list over the
//! priorities of its leaf clusters (in aggregate order), each priority with
//! its cluster's settings (drops, circuit breaking, load reporting, TLS,
//! endpoint policy) and its localities, and the endpoint list with the
//! hierarchical paths that route each endpoint to its priority and
//! locality (gRFCs A27, A28, A37, A56).
//!
//! Priority child names stay the same across updates while their
//! localities do (`<cluster>[child<n>]`), so a child policy is reused
//! rather than rebuilt when priorities shift.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::rc::Rc;

use serde_json::{Value, json};

use crate::config::{ClusterChildren, XdsConfig};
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

/// Remembers the priority child names of one top-level cluster.
#[derive(Debug, Default)]
pub struct PriorityNamer {
    /// Child name → (leaf cluster, its localities), from the last tree.
    previous: BTreeMap<String, (String, BTreeSet<LocalityId>)>,
    next_index: BTreeMap<String, u64>,
}

impl PriorityNamer {
    fn assign(
        &mut self,
        cluster: &str,
        localities: &BTreeSet<LocalityId>,
        used: &mut BTreeSet<String>,
    ) -> String {
        // A previous child of the same cluster sharing a locality.
        let reuse = self.previous.iter().find(|(name, (c, locs))| {
            c == cluster && !used.contains(*name) && !locs.is_disjoint(localities)
        });
        let name = match reuse {
            Some((name, _)) => name.clone(),
            None => loop {
                let n = self.next_index.entry(cluster.to_owned()).or_default();
                let name = format!("{cluster}[child{n}]");
                *n += 1;
                if !used.contains(&name) && !self.previous.contains_key(&name) {
                    break name;
                }
            },
        };
        used.insert(name.clone());
        name
    }

    /// The tree of top-level cluster `cluster` in `config`. `dns` gives
    /// the resolved addresses of LOGICAL_DNS clusters, by cluster name.
    pub fn build(
        &mut self,
        config: &XdsConfig,
        cluster: &str,
        dns: &BTreeMap<String, Vec<SocketAddr>>,
    ) -> Result<ClusterTree, String> {
        let top = config
            .clusters
            .get(cluster)
            .ok_or_else(|| format!("cluster {cluster:?} is not in the configuration"))?
            .as_ref()
            .map_err(|e| format!("cluster {cluster:?}: {e}"))?;
        let leaves: Vec<String> = match &top.children {
            ClusterChildren::Aggregate(leaves) => leaves.clone(),
            _ => vec![cluster.to_owned()],
        };

        let mut used = BTreeSet::new();
        // Why leaves contribute nothing, for the error if none does.
        let mut reasons: Vec<String> = Vec::new();
        let mut assigned = BTreeMap::new();
        let mut tree = ClusterTree {
            priorities: Vec::new(),
            endpoints: Vec::new(),
        };
        for leaf in &leaves {
            let cc = match config.clusters.get(leaf) {
                Some(Ok(cc)) => cc,
                Some(Err(e)) => {
                    reasons.push(format!("{leaf}: {e}"));
                    continue;
                }
                None => continue,
            };
            let c = &cc.cluster;
            // (localities with their endpoints) per priority.
            type Locs = Vec<(LocalityId, u32, Vec<TreeEndpointSrc>)>;
            let (priorities, drops, eds_service_name, ignore_rr): (Vec<Locs>, _, _, _) =
                match &cc.children {
                    ClusterChildren::Endpoints(Ok(cla)) => (
                        cla.priorities
                            .iter()
                            .map(|p| {
                                p.iter()
                                    .map(|l| {
                                        (
                                            l.locality.clone(),
                                            l.weight,
                                            l.endpoints
                                                .iter()
                                                .map(|e| TreeEndpointSrc {
                                                    addresses: e.addresses.clone(),
                                                    weight: e.weight,
                                                    health: e.health,
                                                    hostname: e.hostname.clone(),
                                                })
                                                .collect(),
                                        )
                                    })
                                    .collect()
                            })
                            .collect(),
                        cla.drop_overloads.clone(),
                        match &c.kind {
                            crate::resource::cluster::ClusterKind::Eds { service_name } => {
                                service_name.clone()
                            }
                            _ => None,
                        },
                        true,
                    ),
                    // An EDS cluster without endpoints contributes no
                    // priority.
                    ClusterChildren::Endpoints(Err(e)) => {
                        reasons.push(format!("{leaf}: endpoints: {e}"));
                        continue;
                    }
                    // gRFC A61: the addresses DNS returns make one endpoint, so
                    // whatever the cluster's policy, the channel connects to
                    // one of them at a time (racing them, Happy Eyeballs). It
                    // takes the name looked up, with its port, as its hostname
                    // (gRFC A81).
                    ClusterChildren::Dns { host, port } => {
                        let hostname = if host.contains(':') && !host.starts_with('[') {
                            format!("[{host}]:{port}")
                        } else {
                            format!("{host}:{port}")
                        };
                        let eps = dns
                            .get(leaf)
                            .filter(|addrs| !addrs.is_empty())
                            .map(|addrs| TreeEndpointSrc {
                                addresses: addrs.clone(),
                                weight: 1,
                                health: HealthStatus::Unknown,
                                hostname: hostname.clone(),
                            })
                            .into_iter()
                            .collect();
                        (
                            vec![vec![(LocalityId::default(), 1, eps)]],
                            Vec::new(),
                            None,
                            false,
                        )
                    }
                    ClusterChildren::Aggregate(_) => continue,
                };
            for localities in priorities {
                let ids: BTreeSet<LocalityId> =
                    localities.iter().map(|(l, _, _)| l.clone()).collect();
                let name = self.assign(leaf, &ids, &mut used);
                assigned.insert(name.clone(), (leaf.clone(), ids));
                let child_name: Rc<str> = Rc::from(name.as_str());
                for (loc, weight, eps) in &localities {
                    let loc_name: Rc<str> = Rc::from(locality_name(loc).as_str());
                    for e in eps {
                        if !e.health.is_usable() && !c.override_host_status.contains(&e.health) {
                            continue;
                        }
                        tree.endpoints.push(TreeEndpoint {
                            addresses: e.addresses.clone(),
                            weight: weight.saturating_mul(e.weight),
                            path: vec![child_name.clone()],
                            locality: (loc_name.clone(), *weight),
                            health: e.health,
                            hostname: e.hostname.clone(),
                        });
                    }
                }
                tree.priorities.push(PriorityChild {
                    name,
                    cluster: leaf.clone(),
                    eds_service_name: eds_service_name.clone(),
                    drop_overloads: drops.clone(),
                    max_concurrent_requests: c.max_concurrent_requests,
                    lrs_to_self: c.lrs_to_self,
                    upstream_tls: c.upstream_tls.clone(),
                    lb_policy: c.lb_policy.clone(),
                    outlier_detection: c.outlier_detection.clone(),
                    override_host_status: c.override_host_status.clone(),
                    ignore_reresolution_requests: ignore_rr,
                    localities: localities.iter().map(|(l, w, _)| (l.clone(), *w)).collect(),
                });
            }
        }
        self.previous = assigned;
        if tree.priorities.is_empty() {
            if !reasons.is_empty() {
                return Err(reasons.join("; "));
            }
            return Err(format!("cluster {cluster:?} has no usable endpoints"));
        }
        Ok(tree)
    }
}

struct TreeEndpointSrc {
    addresses: Vec<SocketAddr>,
    weight: u32,
    health: HealthStatus,
    hostname: String,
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

/// An endpoint policy in `loadBalancingConfig` form.
pub fn lb_policy_json(p: &LbPolicy) -> Value {
    match p {
        LbPolicy::RoundRobin => json!({"round_robin": {}}),
        LbPolicy::PickFirst {
            shuffle_address_list,
        } => json!({"pick_first": {"shuffleAddressList": shuffle_address_list}}),
        LbPolicy::RingHash {
            min_ring_size,
            max_ring_size,
        } => json!({"ring_hash_experimental": {
            "minRingSize": min_ring_size, "maxRingSize": max_ring_size}}),
        LbPolicy::LeastRequest { choice_count } => {
            json!({"least_request_experimental": {"choiceCount": choice_count}})
        }
        LbPolicy::WeightedRoundRobin(w) => json!({"weighted_round_robin": {
            "enableOobLoadReport": w.enable_oob_load_report,
            "oobReportingPeriod": duration_json(w.oob_reporting_period),
            "blackoutPeriod": duration_json(w.blackout_period),
            "weightExpirationPeriod": duration_json(w.weight_expiration_period),
            "weightUpdatePeriod": duration_json(w.weight_update_period),
            "errorUtilizationPenalty": w.error_utilization_penalty,
        }}),
        LbPolicy::WrrLocality(child) => {
            json!({"wrr_locality_experimental": {"childPolicy": [lb_policy_json(child)]}})
        }
    }
}

fn duration_json(d: std::time::Duration) -> String {
    if d.subsec_nanos() == 0 {
        format!("{}s", d.as_secs())
    } else {
        format!("{}.{:09}s", d.as_secs(), d.subsec_nanos())
    }
}

fn outlier_json(od: &OutlierDetection, child: Value) -> Value {
    let mut v = json!({
        "interval": duration_json(od.interval),
        "baseEjectionTime": duration_json(od.base_ejection_time),
        "maxEjectionTime": duration_json(od.max_ejection_time),
        "maxEjectionPercent": od.max_ejection_percent,
        "childPolicy": [child],
    });
    if let Some(s) = &od.success_rate {
        v["successRateEjection"] = json!({
            "stdevFactor": s.stdev_factor,
            "enforcementPercentage": s.enforcement_percentage,
            "minimumHosts": s.minimum_hosts,
            "requestVolume": s.request_volume,
        });
    }
    if let Some(f) = &od.failure_percentage {
        v["failurePercentageEjection"] = json!({
            "threshold": f.threshold,
            "enforcementPercentage": f.enforcement_percentage,
            "minimumHosts": f.minimum_hosts,
            "requestVolume": f.request_volume,
        });
    }
    v
}

#[cfg(test)]
mod tests;
