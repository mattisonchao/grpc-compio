//! The `xds:` name resolver ([gRFC A27], [gRFC A28]).
//!
//! It watches the listener of a target (`xds:///service` or
//! `xds://authority/service`) through a [`ConfigWatcher`] and turns each
//! complete configuration into a channel update:
//!
//! - the endpoints of every cluster the routes use, under the hierarchical
//!   path `cluster:<name>`, `<cluster>[child<n>]` (their priority), with
//!   their [`Locality`] for `wrr_locality`;
//! - a service config: `xds_cluster_manager_experimental` with a
//!   `cds_experimental` child per cluster, each holding the cluster's
//!   priority tree (or its error);
//! - the [`RouteTable`] as the config selector, which routes each call.
//!
//! LOGICAL_DNS clusters are resolved with the runtime's DNS on each update.
//!
//! [gRFC A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
//! [gRFC A28]: https://github.com/grpc/proposal/blob/master/A28-xds-traffic-splitting-and-routing.md

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::Status;
use grpc_compio::client::lb::Locality;
use grpc_compio::client::{ConfigSelector, NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::rt;
use serde_json::{Value, json};

use crate::client::XdsClient;
use crate::cluster_tree::PriorityNamer;
use crate::config::{ClusterChildren, ConfigWatcher, XdsConfig};
use crate::lb::EndpointHealth;
use crate::routing::{CLUSTER_PREFIX, RouteTable};

/// A target that is not an `xds:` URI, or whose authority the bootstrap
/// does not know.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid xDS target {target:?}: {reason}")]
pub struct TargetError {
    target: String,
    reason: String,
}

/// The resolver of one `xds:` channel.
pub struct XdsResolver {
    watcher: ConfigWatcher,
    namers: BTreeMap<String, PriorityNamer>,
    /// The routes of the last update.
    pub(crate) routes: Option<RouteTable>,
}

impl std::fmt::Debug for XdsResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XdsResolver").finish_non_exhaustive()
    }
}

/// The config selector an [`XdsResolver`] hands the channel: the routes of
/// the current configuration.
#[derive(Debug)]
pub struct XdsConfigSelector {
    /// The routes.
    pub routes: RouteTable,
}

impl ConfigSelector for XdsConfigSelector {}

impl XdsResolver {
    /// A resolver for `target` (`xds:///service` or
    /// `xds://authority/service`) on `client`.
    pub fn new(client: &XdsClient, target: &str) -> Result<Self, TargetError> {
        let err = |reason: &str| TargetError {
            target: target.to_owned(),
            reason: reason.to_owned(),
        };
        let rest = target
            .strip_prefix("xds://")
            .ok_or_else(|| err("the scheme must be xds"))?;
        let (authority, service) = rest
            .split_once('/')
            .ok_or_else(|| err("no path after the authority"))?;
        let service = service.trim_start_matches('/');
        if service.is_empty() {
            return Err(err("no service name"));
        }
        let listener = client
            .bootstrap()
            .listener_resource_name_for(authority, service)
            .map_err(|e| err(&e.to_string()))?;
        Ok(XdsResolver {
            watcher: ConfigWatcher::new(client, &listener, service),
            namers: BTreeMap::new(),
            routes: None,
        })
    }

    /// The channel update for `config`, with LOGICAL_DNS clusters resolved
    /// to `dns`.
    pub(crate) fn update_for(
        &mut self,
        config: Rc<XdsConfig>,
        dns: &BTreeMap<String, Vec<SocketAddr>>,
    ) -> ResolverUpdate {
        let routes = RouteTable::new(config.clone());
        let mut endpoints = Vec::new();
        let mut children = serde_json::Map::new();
        for child in routes.children() {
            let Some(cluster) = child.strip_prefix(CLUSTER_PREFIX) else {
                continue;
            };
            let namer = self.namers.entry(cluster.to_owned()).or_default();
            let cds = match namer.build(&config, cluster, dns) {
                Ok(tree) => {
                    for e in &tree.endpoints {
                        let mut path: Vec<Rc<str>> = vec![child.clone()];
                        path.extend(e.path.iter().cloned());
                        endpoints.push(
                            ResolvedEndpoint::new(e.addresses.iter().copied())
                                .with_weight(e.weight)
                                .with_path(path)
                                .with_attribute(Locality::new(e.locality.0.clone(), e.locality.1))
                                .with_attribute(EndpointHealth(e.health)),
                        );
                    }
                    json!({"cluster": cluster, "childPolicy": [tree.to_json()]})
                }
                Err(e) => json!({"cluster": cluster, "error": e}),
            };
            children.insert(
                child.to_string(),
                json!({"childPolicy": [{"cds_experimental": cds}]}),
            );
        }
        // Clusters no longer routed to start over if they come back.
        let used: Vec<String> = routes
            .children()
            .iter()
            .filter_map(|c| c.strip_prefix(CLUSTER_PREFIX).map(str::to_owned))
            .collect();
        self.namers.retain(|c, _| used.contains(c));
        let service_config: Value = json!({
            "loadBalancingConfig": [{"xds_cluster_manager_experimental": {"children": children}}]
        });
        self.routes = Some(routes.clone());
        ResolverUpdate::new(endpoints)
            .with_service_config(service_config.to_string())
            .with_config_selector(Rc::new(XdsConfigSelector { routes }))
    }
}

/// Resolves the LOGICAL_DNS clusters of `config`.
async fn resolve_dns(config: &XdsConfig) -> BTreeMap<String, Vec<SocketAddr>> {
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

impl NameResolver for XdsResolver {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        let config = self
            .watcher
            .next()
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let dns = resolve_dns(&config).await;
        Ok(self.update_for(config, &dns))
    }
}

#[cfg(test)]
mod tests;
