use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::rc::Rc;

use super::{ClusterTree, PriorityChild, TreeEndpoint, TreeEndpointSrc, locality_name};
use crate::config::{ClusterChildren, XdsConfig};
use crate::resource::endpoint::{HealthStatus, LocalityId};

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
                } // coverage: unreachable (names come from a counter that only goes up, so the first is free)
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
                                                    proxy: c
                                                        .http_connect
                                                        .then(|| proxy_address(e, l))
                                                        .flatten(),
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
                                proxy: None,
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
                            proxy: e.proxy,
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
                    lrs_report_endpoint_metrics: c.lrs_report_endpoint_metrics.clone(),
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

/// The metadata key of an endpoint's HTTP proxy (gRFC A86).
const PROXY_ADDRESS_KEY: &str = "envoy.http11_proxy_transport_socket.proxy_address";

/// The proxy address of `endpoint`: under [`PROXY_ADDRESS_KEY`] in its
/// metadata, else in its locality's. A value of another type is ignored.
fn proxy_address(
    endpoint: &crate::resource::endpoint::Endpoint,
    locality: &crate::resource::endpoint::LocalityEndpoints,
) -> Option<SocketAddr> {
    use crate::resource::{Metadata, MetadataValue};
    let address = |metadata: &Metadata| match metadata.get(PROXY_ADDRESS_KEY) {
        Some(MetadataValue::Address(address)) => Some(*address),
        _ => None,
    };
    address(&endpoint.metadata).or_else(|| address(&locality.metadata))
}
