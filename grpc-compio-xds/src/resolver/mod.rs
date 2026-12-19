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
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::{Rc, Weak};
use std::task::Poll;

use grpc_compio::Status;
use grpc_compio::client::lb::Locality;
use grpc_compio::client::{ConfigSelector, NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::rt;
use serde_json::{Value, json};

use crate::client::XdsClient;
use crate::cluster_tree::PriorityNamer;
use crate::config::{ClusterChildren, ConfigWatcher, XdsConfig};
use crate::lb::EndpointHealth;
use crate::routing::{CLUSTER_PREFIX, ChildToken, PLUGIN_PREFIX, Released, RouteTable};

/// A target that is not an `xds:` URI, or whose authority the bootstrap
/// does not know.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid xDS target {target:?}: {reason}")]
pub struct TargetError {
    target: String,
    reason: String,
}

mod rls;

/// Resolved LOGICAL_DNS clusters, by cluster.
type DnsAnswers = BTreeMap<String, Vec<SocketAddr>>;

/// The resolver of one `xds:` channel.
pub struct XdsResolver {
    watcher: ConfigWatcher,
    namers: BTreeMap<String, PriorityNamer>,
    /// The routes of the last update.
    pub(crate) routes: Option<RouteTable>,
    /// The config and DNS answers of the last update.
    last: Option<(Rc<XdsConfig>, DnsAnswers)>,
    /// Each child's last service config entry and endpoints.
    cache: BTreeMap<Rc<str>, (Value, Vec<ResolvedEndpoint>)>,
    /// The children in use: routed to now, or held by calls.
    tracked: BTreeMap<Rc<str>, Weak<ChildToken>>,
    /// Fired when the last call of a retained child ends.
    released: Rc<Released>,
    /// Look LOGICAL_DNS clusters up again.
    refresh_dns: bool,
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
    /// The handle the RLS policy subscribes its targets with (gRFC A74).
    /// Subscribed clusters' trees and endpoints appear in the next updates,
    /// under the RLS plugin's cluster manager child.
    pub fn dynamic_clusters(&self) -> crate::config::DynamicClusters {
        self.watcher.dynamic_clusters()
    }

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
            last: None,
            cache: BTreeMap::new(),
            tracked: BTreeMap::new(),
            released: Rc::new(Released::default()),
            refresh_dns: false,
        })
    }

    /// The channel update for `config`, with LOGICAL_DNS clusters resolved
    /// to `dns`. Clusters no longer routed to stay while calls routed to
    /// them still run (gRFC A28).
    pub(crate) fn update_for(
        &mut self,
        config: Rc<XdsConfig>,
        dns: &BTreeMap<String, Vec<SocketAddr>>,
    ) -> ResolverUpdate {
        self.last = Some((config.clone(), dns.clone()));
        let routes = RouteTable::new(config.clone());
        let current = routes.children();
        for child in &current {
            let entry = if let Some(cluster) = child.strip_prefix(CLUSTER_PREFIX) {
                let namer = self.namers.entry(cluster.to_owned()).or_default();
                let mut endpoints = Vec::new();
                let cds = match namer.build(&config, cluster, dns) {
                    Ok(tree) => {
                        endpoints = endpoints_of(&tree, std::slice::from_ref(child));
                        json!({"cluster": cluster, "childPolicy": [tree.to_json()]})
                    }
                    Err(e) => json!({"cluster": cluster, "error": e}),
                };
                (
                    json!({"childPolicy": [{"cds_experimental": cds}]}),
                    endpoints,
                )
            } else if let Some(plugin) = child.strip_prefix(PLUGIN_PREFIX) {
                match self.plugin_child(&config, child, plugin, dns) {
                    Some(entry) => entry,
                    None => continue,
                }
            } else {
                continue;
            };
            self.cache.insert(child.clone(), entry);
        }

        // The previous table goes now; children it routed to that calls
        // still hold stay, and wake the resolver when their last call ends.
        self.routes = Some(routes.clone());
        let mut tracked: BTreeMap<Rc<str>, Weak<ChildToken>> = routes
            .tokens()
            .map(|t| (t.child.clone(), Rc::downgrade(t)))
            .collect();
        for (child, weak) in std::mem::take(&mut self.tracked) {
            if tracked.contains_key(&child) {
                continue;
            }
            if let Some(token) = weak.upgrade() {
                *token.retained_by.borrow_mut() = Some(self.released.clone());
                tracked.insert(child, weak);
            }
        }
        self.tracked = tracked;
        self.cache.retain(|c, _| self.tracked.contains_key(c));
        let mut clusters: Vec<String> = self
            .tracked
            .keys()
            .filter_map(|c| c.strip_prefix(CLUSTER_PREFIX).map(str::to_owned))
            .collect();
        clusters.extend(config.dynamic_clusters.iter().cloned());
        // Clusters gone for good start over if they come back.
        self.namers.retain(|c, _| clusters.contains(c));

        let mut endpoints = Vec::new();
        let mut children = serde_json::Map::new();
        for (child, (json, eps)) in &self.cache {
            children.insert(child.to_string(), json.clone());
            endpoints.extend(eps.iter().cloned());
        }
        let service_config: Value = json!({
            "loadBalancingConfig": [{"xds_cluster_manager_experimental": {"children": children}}]
        });
        ResolverUpdate::new(endpoints)
            .with_service_config(service_config.to_string())
            .with_config_selector(Rc::new(XdsConfigSelector { routes }))
    }

    /// The cluster manager entry of an RLS cluster specifier plugin (gRFC
    /// A37): `rls_experimental` with a `cds_experimental` child template that
    /// carries the trees of the clusters subscribed at call time (gRFC A74),
    /// and their endpoints under `<plugin child>/<cluster>`. `None` when the
    /// plugin's config can't be used (calls routed to it then fail).
    fn plugin_child(
        &mut self,
        config: &Rc<XdsConfig>,
        child: &Rc<str>,
        plugin: &str,
        dns: &BTreeMap<String, Vec<SocketAddr>>,
    ) -> Option<(Value, Vec<ResolvedEndpoint>)> {
        let spec = config.route_config.cluster_specifier_plugins.get(plugin)?;
        let route_lookup_config = match rls::route_lookup_config_json(&spec.config) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(plugin, error = %e, "unusable RLS plugin config");
                return None;
            }
        };
        let mut trees = serde_json::Map::new();
        let mut endpoints = Vec::new();
        for name in &config.dynamic_clusters {
            if !config.clusters.contains_key(name) {
                // Not answered yet: its cds child waits.
                continue;
            }
            let namer = self.namers.entry(name.clone()).or_default();
            let tree = match namer.build(config, name, dns) {
                Ok(tree) => {
                    endpoints.extend(endpoints_of(
                        &tree,
                        &[child.clone(), Rc::from(name.as_str())],
                    ));
                    json!({"childPolicy": [tree.to_json()]})
                }
                Err(e) => json!({"error": e}),
            };
            trees.insert(name.clone(), tree);
        }
        let rls = json!({"rls_experimental": {
            "routeLookupConfig": route_lookup_config,
            "childPolicy": [{"cds_experimental": {"trees": trees}}],
            "childPolicyConfigTargetFieldName": "cluster",
        }});
        Some((json!({"childPolicy": [rls]}), endpoints))
    }
}

/// The endpoints of a cluster tree, under `prefix`.
fn endpoints_of(
    tree: &crate::cluster_tree::ClusterTree,
    prefix: &[Rc<str>],
) -> Vec<ResolvedEndpoint> {
    tree.endpoints
        .iter()
        .map(|e| {
            let mut path: Vec<Rc<str>> = prefix.to_vec();
            path.extend(e.path.iter().cloned());
            ResolvedEndpoint::new(e.addresses.iter().copied())
                .with_weight(e.weight)
                .with_path(path)
                .with_attribute(Locality::new(e.locality.0.clone(), e.locality.1))
                .with_attribute(EndpointHealth(e.health))
        })
        .collect()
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

enum Next {
    Config(Result<Rc<XdsConfig>, crate::config::ConfigError>),
    Released,
    RefreshDns,
}

impl NameResolver for XdsResolver {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        let next = poll_fn(|cx| {
            if let Poll::Ready(c) = self.watcher.poll_next(cx) {
                return Poll::Ready(Next::Config(c));
            }
            let has_dns = self.last.as_ref().is_some_and(|(_, dns)| !dns.is_empty());
            if std::mem::take(&mut self.refresh_dns) && has_dns {
                return Poll::Ready(Next::RefreshDns);
            }
            if self.released.fired.replace(false) && self.last.is_some() {
                return Poll::Ready(Next::Released);
            }
            *self.released.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
        match next {
            Next::Config(c) => {
                let config = c.map_err(|e| Status::unavailable(e.to_string()))?;
                let dns = resolve_dns(&config).await;
                Ok(self.update_for(config, &dns))
            }
            Next::Released => {
                let (config, dns) = self.last.clone().expect("checked");
                Ok(self.update_for(config, &dns))
            }
            Next::RefreshDns => {
                let (config, _) = self.last.clone().expect("checked");
                let dns = resolve_dns(&config).await;
                Ok(self.update_for(config, &dns))
            }
        }
    }

    /// A connection failed: LOGICAL_DNS clusters are looked up again with
    /// the next update. (EDS clusters ignore re-resolution requests.)
    fn resolve_now(&mut self) {
        self.refresh_dns = true;
    }
}

#[cfg(test)]
mod tests;
