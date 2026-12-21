use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::{Rc, Weak};
use std::task::Poll;

use grpc_compio::Status;
use grpc_compio::client::lb::{EndpointLabels, Hostname, Locality, Registry};
use grpc_compio::client::resolver::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::metrics::BACKEND_SERVICE;
use grpc_compio::rt;
use grpc_compio::transport::TransportSecurity;
use serde_json::{Value, json};

use super::selector::XdsConfigSelector;
use super::{DnsAnswers, TargetError, Tls, TlsKey, rls};
use crate::client::XdsClient;
use crate::cluster_tree::PriorityNamer;
use crate::config::{ClusterChildren, ConfigWatcher, XdsConfig};
use crate::lb::EndpointHealth;
use crate::resource::cluster::UpstreamTls;
use crate::routing::{CLUSTER_PREFIX, ChildToken, PLUGIN_PREFIX, Released, RouteTable};

/// The resolver of one `xds:` channel.
pub struct XdsResolver {
    watcher: ConfigWatcher,
    /// The service name: the channel's host, for RLS keys.
    service: String,
    namers: BTreeMap<String, PriorityNamer>,
    providers: crate::certs::Providers,
    /// Whether clusters' TLS secures their endpoints (gRFC A29).
    xds_credentials: bool,
    /// The client's experiment guards (A101's revert switch, A113).
    experiments: crate::resource::experiments::Experiments,
    /// The TLS of each leaf cluster and SNI (gRFC A101), kept while its
    /// config is the same so its subchannels are too.
    tls: BTreeMap<TlsKey, (UpstreamTls, TransportSecurity)>,
    /// Last update's `tls`: entries this update doesn't use are dropped.
    stale_tls: BTreeMap<TlsKey, (UpstreamTls, TransportSecurity)>,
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
    /// This channel's id, for hash policies that hash it.
    channel_id: u64,
    /// Look LOGICAL_DNS clusters up again.
    refresh_dns: bool,
    /// The GCP authentication filters' credentials, kept across updates
    /// (gRFC A83).
    #[cfg(feature = "gcp-authn")]
    gcp_authn: Rc<crate::gcp_authn::GcpAuthnState>,
}

impl std::fmt::Debug for XdsResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XdsResolver").finish_non_exhaustive()
    }
}

impl XdsResolver {
    /// The handle the RLS policy subscribes its targets with (gRFC A74).
    /// Subscribed clusters' trees and endpoints appear in the next updates,
    /// under the RLS plugin's cluster manager child.
    pub fn dynamic_clusters(&self) -> crate::config::DynamicClusters {
        self.watcher.dynamic_clusters()
    }

    /// The load-balancing policies for this resolver's channel:
    /// [`lb::registry`](crate::lb::registry)'s, and `rls_experimental` for
    /// routes to a route lookup cluster specifier plugin, subscribing the
    /// clusters it names through this resolver (gRFC A74). Clusters that
    /// report load report it to `loads`.
    pub fn registry(&self, loads: Rc<crate::lb::LoadStore>) -> Registry {
        let mut registry = crate::lb::registry(loads);
        registry.register(crate::lb::rls_policy(
            self.dynamic_clusters(),
            &self.service,
        ));
        registry
    }

    /// A resolver for `target` (`xds:///service` or
    /// `xds://authority/service`) on `client`. Virtual hosts are matched
    /// against the service name.
    pub fn new(client: &XdsClient, target: &str) -> Result<Self, TargetError> {
        Self::resolving(client, target, None)
    }

    /// As [`new`](Self::new), with virtual hosts matched against
    /// `authority` instead of the service name: for a channel whose calls
    /// carry that authority ([`Endpoint::authority`]), as gRPC matches the
    /// channel's default authority.
    ///
    /// [`Endpoint::authority`]: grpc_compio::client::Endpoint::authority
    pub fn with_authority(
        client: &XdsClient,
        target: &str,
        authority: &str,
    ) -> Result<Self, TargetError> {
        Self::resolving(client, target, Some(authority))
    }

    fn resolving(
        client: &XdsClient,
        target: &str,
        data_plane_authority: Option<&str>,
    ) -> Result<Self, TargetError> {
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
            watcher: ConfigWatcher::new(client, &listener, data_plane_authority.unwrap_or(service)),
            service: service.to_owned(),
            namers: BTreeMap::new(),
            providers: crate::certs::Providers::new(client.bootstrap().clone()),
            xds_credentials: false,
            experiments: client.experiments(),
            tls: BTreeMap::new(),
            stale_tls: BTreeMap::new(),
            routes: None,
            last: None,
            cache: BTreeMap::new(),
            tracked: BTreeMap::new(),
            released: Rc::new(Released::default()),
            channel_id: rt::random_u64(),
            refresh_dns: false,
            #[cfg(feature = "gcp-authn")]
            gcp_authn: Rc::default(),
        })
    }

    /// The GCP authentication filters fetch tokens from the metadata server
    /// at `uri` (tests).
    #[cfg(all(test, feature = "gcp-authn"))]
    pub(crate) fn gcp_metadata_server(mut self, uri: http::Uri) -> Self {
        self.gcp_authn = Rc::new(crate::gcp_authn::GcpAuthnState::with_metadata_server(uri));
        self
    }

    /// Secures each cluster's endpoints with the TLS of its
    /// `UpstreamTlsContext` (gRFC A29): roots and an optional identity from
    /// the bootstrap's certificate providers, and the server certificate
    /// checked by its SAN matchers. Off by default: endpoints then use the
    /// channel's own TLS or plaintext (the fallback credentials), as
    /// clusters without TLS do either way.
    pub fn xds_credentials(mut self, on: bool) -> Self {
        self.xds_credentials = on;
        self
    }

    /// The TLS of the leaf cluster `cluster` for endpoints sending `sni`,
    /// built once per config.
    fn cluster_tls(
        &mut self,
        cluster: &str,
        tls: &UpstreamTls,
        sni: Option<&str>,
    ) -> Result<TransportSecurity, String> {
        let key = (cluster.to_owned(), sni.map(str::to_owned));
        if let Some((config, built)) = self.tls.get(&key)
            && config == tls
        {
            return Ok(built.clone());
        }
        if let Some((config, built)) = self.stale_tls.remove(&key)
            && config == *tls
        {
            self.tls.insert(key, (config, built.clone()));
            return Ok(built);
        }
        let channel_authority_sni = self.experiments.use_channel_authority_if_no_sni;
        let built = self
            .providers
            .client_tls(tls, sni, channel_authority_sni)
            .map_err(|e| format!("cluster {cluster:?}: {e}"))?;
        self.tls.insert(key, (tls.clone(), built.clone()));
        Ok(built)
    }

    /// The tree of `cluster`, with the TLS of each of its priorities when
    /// xDS credentials are on.
    fn secured_tree(
        &mut self,
        config: &XdsConfig,
        cluster: &str,
        dns: &BTreeMap<String, Vec<SocketAddr>>,
    ) -> Result<(crate::cluster_tree::ClusterTree, Tls), String> {
        let tree = self
            .namers
            .entry(cluster.to_owned())
            .or_default()
            .build_with(config, cluster, dns, self.experiments.pf_weighted_shuffling)?;
        let mut tls = Tls::new();
        if self.xds_credentials {
            for p in &tree.priorities {
                let Some(upstream) = &p.upstream_tls else {
                    continue;
                };
                let hostnames: BTreeSet<&str> = tree
                    .endpoints
                    .iter()
                    .filter(|e| e.path.first().is_some_and(|n| **n == *p.name))
                    .map(|e| e.hostname.as_str())
                    .collect();
                let mut by_hostname = BTreeMap::new();
                for hostname in hostnames {
                    let sni = crate::certs::sni_for(upstream, hostname);
                    by_hostname.insert(
                        hostname.to_owned(),
                        self.cluster_tls(&p.cluster, upstream, sni)?,
                    );
                }
                tls.insert(p.name.clone(), by_hostname);
            }
        }
        Ok((tree, tls))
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
        // TLS this update doesn't build again goes at its end.
        self.stale_tls = std::mem::take(&mut self.tls);
        let routes = RouteTable::new(config.clone());
        let current = routes.children();
        for child in &current {
            let entry = if let Some(cluster) = child.strip_prefix(CLUSTER_PREFIX) {
                let mut endpoints = Vec::new();
                let cds = match self.secured_tree(&config, cluster, dns) {
                    Ok((tree, tls)) => {
                        endpoints = endpoints_of(&tree, std::slice::from_ref(child), &tls);
                        let mut cds = tree_json(&tree, cluster);
                        cds["cluster"] = json!(cluster);
                        cds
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
                continue; // coverage: unreachable (every child name has the cluster or the plugin prefix)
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
        self.stale_tls.clear();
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
        let selector = XdsConfigSelector::new(routes, self.channel_id);
        // The caches of GCP authentication filters (and composite filters
        // that may hold them) still in the listener carry over.
        #[cfg(feature = "gcp-authn")]
        let selector = {
            use crate::resource::filter::HttpFilterConfig;
            let instances: Vec<&str> = config
                .listener
                .http_connection_manager
                .http_filters
                .iter()
                .filter(|f| {
                    matches!(
                        f.config,
                        HttpFilterConfig::GcpAuthn(_) | HttpFilterConfig::Composite(_)
                    )
                })
                .map(|f| f.name.as_str())
                .collect();
            self.gcp_authn.retain(&instances);
            selector.gcp_authn(self.gcp_authn.clone())
        };
        ResolverUpdate::new(endpoints)
            .with_service_config(service_config.to_string())
            .with_config_selector(Rc::new(selector))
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
            let tree = match self.secured_tree(config, name, dns) {
                Ok((tree, tls)) => {
                    endpoints.extend(endpoints_of(
                        &tree,
                        &[child.clone(), Rc::from(name.as_str())],
                        &tls,
                    ));
                    tree_json(&tree, name)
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

/// The `cds_experimental` config of `cluster`'s `tree`: its child policy,
/// and for a cluster that isn't an aggregate (all its priorities come from
/// it), its name as the `backendService` its policies label their metrics
/// with (gRFC A89).
fn tree_json(tree: &crate::cluster_tree::ClusterTree, cluster: &str) -> Value {
    let mut cds = json!({"childPolicy": [tree.to_json()]});
    if !tree.priorities.is_empty() && tree.priorities.iter().all(|p| p.cluster == cluster) {
        cds["backendService"] = json!(cluster);
    }
    cds
}

/// The endpoints of a cluster tree, under `prefix`, each with the TLS of
/// its priority if it has one.
fn endpoints_of(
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
