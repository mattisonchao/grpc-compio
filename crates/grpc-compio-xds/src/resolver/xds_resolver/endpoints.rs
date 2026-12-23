//! What a cluster tree resolves to: its `cds_experimental` config, its
//! endpoints, and the addresses of its LOGICAL_DNS clusters.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::client::__internal::ResolvedEndpoint;
use grpc_compio::client::__internal::{EndpointLabels, Hostname, Locality};
use grpc_compio::metrics::BACKEND_SERVICE;
use grpc_compio::rt;
use serde_json::{Value, json};

use super::super::Tls;
use crate::config::{ClusterChildren, XdsConfig};
use crate::lb::EndpointHealth;

/// The `cds_experimental` config of `cluster`'s `tree`: its child policy,
/// and for a cluster that isn't an aggregate (all its priorities come from
/// it), its name as the `backendService` its policies label their metrics
/// with (gRFC A89).
pub(super) fn tree_json(tree: &crate::cluster_tree::ClusterTree, cluster: &str) -> Value {
    let mut cds = json!({"childPolicy": [tree.to_json()]});
    if !tree.priorities.is_empty() && tree.priorities.iter().all(|p| p.cluster == cluster) {
        cds["backendService"] = json!(cluster);
    }
    cds
}

/// The endpoints of a cluster tree, under `prefix`, each with the TLS of
/// its priority if it has one.
pub(super) fn endpoints_of(
    tree: &crate::cluster_tree::ClusterTree,
    prefix: &[Rc<str>],
    tls: &Tls,
) -> Vec<ResolvedEndpoint> {
    // The leaf cluster of each priority child: the endpoint's
    // `grpc.lb.backend_service` (gRFC A89, A94), as cluster_impl names it
    // per call.
    let cluster_of: HashMap<&str, Rc<str>> = tree
        .priorities
        .iter()
        .map(|p| (p.name.as_str(), Rc::from(p.cluster.as_str())))
        .collect();
    tree.endpoints
        .iter()
        .map(|e| {
            let mut path: Vec<Rc<str>> = prefix.to_vec();
            path.extend(e.path.iter().cloned());
            let endpoint = ResolvedEndpoint::new(e.addresses.iter().copied())
                .with_weight(e.weight)
                .with_path(path)
                .with_attribute(Locality::new(e.locality.0.clone(), e.locality.1))
                .with_attribute(EndpointHealth(e.health));
            let endpoint = match e.path.first().and_then(|p| cluster_of.get(&**p)) {
                Some(cluster) => endpoint.with_attribute(
                    EndpointLabels::new().with_label(BACKEND_SERVICE, cluster.clone()),
                ),
                None => endpoint, // coverage: unreachable (every tree endpoint's first path segment is a known cluster)
            };
            // The hostname from EDS (or LOGICAL_DNS), for authority
            // rewriting (gRFC A81).
            let endpoint = if e.hostname.is_empty() {
                endpoint
            } else {
                endpoint.with_attribute(Hostname(Rc::from(e.hostname.as_str())))
            };
            // Its HTTP proxy, from EDS metadata (gRFC A86).
            let endpoint = match e.proxy {
                Some(proxy) => endpoint.with_attribute(grpc_compio::client::Proxy::from(proxy)),
                None => endpoint,
            };
            match e
                .path
                .first()
                .and_then(|p| tls.get(&**p))
                .and_then(|by_hostname| by_hostname.get(&e.hostname))
            {
                Some(tls) => endpoint.with_attribute(tls.clone()),
                None => endpoint,
            }
        })
        .collect()
}

/// Resolves the LOGICAL_DNS clusters of `config`.
pub(super) async fn resolve_dns(config: &XdsConfig) -> BTreeMap<String, Vec<SocketAddr>> {
    let mut out = BTreeMap::new();
    for (name, c) in &config.clusters {
        if let Ok(crate::config::ClusterConfig {
            children: ClusterChildren::Dns { host, port },
            ..
        }) = c
        {
            let addrs = rt::lookup_host(host, *port).await.unwrap_or_default();
            out.insert(name.clone(), addrs);
        }
    }
    out
}
