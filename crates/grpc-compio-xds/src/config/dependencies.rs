//! Which resources a channel's xDS configuration needs, and when it is
//! complete: the listener, its route configuration, the virtual host for
//! the channel's authority, every cluster its routes name (with the
//! clusters of aggregate clusters, recursively) and their endpoints.
//!
//! A sans-IO state machine. Its driver watches the resources it asks for,
//! feeds it what the watches report, and publishes each configuration it
//! returns. A configuration is returned only once every resource it needs
//! has an answer (data, an error or "does not exist"), so a channel never
//! sees a configuration torn between versions of its resources.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::resource::cluster::ClusterKind;
use crate::resource::listener::RouteSource;
use crate::resource::route::{ClusterTarget, RouteAction};
use crate::resource::{Cluster, ClusterLoadAssignment, Listener, ResourceType, RouteConfiguration};

/// How deep aggregate clusters may nest.
const MAX_AGGREGATE_DEPTH: usize = 16;

/// A complete xDS configuration for one channel.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct XdsConfig {
    /// The listener.
    pub listener: Rc<Listener>,
    /// Its route configuration (inline or from RDS).
    pub route_config: Rc<RouteConfiguration>,
    /// The index of the virtual host chosen for the channel's authority in
    /// [`route_config`](Self::route_config).
    pub virtual_host: usize,
    /// Every cluster the routes need, with the clusters under aggregate
    /// clusters, by name. A cluster that failed carries its error.
    pub clusters: BTreeMap<String, Result<ClusterConfig, String>>,
    /// The clusters subscribed at call time (by RLS). Those with every
    /// answer in are in [`clusters`](Self::clusters) too.
    pub dynamic_clusters: BTreeSet<String>,
}

impl XdsConfig {
    /// The chosen virtual host.
    pub fn virtual_host(&self) -> &crate::resource::route::VirtualHost {
        &self.route_config.virtual_hosts[self.virtual_host]
    }
}

/// A cluster and what is under it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ClusterConfig {
    /// The cluster resource.
    pub cluster: Rc<Cluster>,
    /// Its endpoints, or the leaf clusters of an aggregate cluster.
    pub children: ClusterChildren,
}

/// What is under a cluster.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ClusterChildren {
    /// An EDS cluster's endpoints, or why there are none.
    Endpoints(Result<Rc<ClusterLoadAssignment>, String>),
    /// A LOGICAL_DNS cluster: the channel resolves the host itself.
    Dns {
        /// The host name.
        host: String,
        /// The port.
        port: u16,
    },
    /// An aggregate cluster: its leaf (EDS or DNS) clusters in priority
    /// order, each listed once.
    Aggregate(Vec<String>),
}

/// What a watch said about a resource.
#[derive(Debug, Clone)]
pub(crate) enum Answer<T> {
    Data(Rc<T>),
    /// An error with no data to fall back on.
    Error(String),
    DoesNotExist,
}

impl<T> Answer<T> {
    fn result(&self, what: &str) -> Result<Rc<T>, String> {
        match self {
            Answer::Data(d) => Ok(d.clone()),
            Answer::Error(e) => Err(e.clone()),
            Answer::DoesNotExist => Err(format!("{what} does not exist")),
        }
    }
}

/// A watch the driver should start or stop.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct WatchKey {
    pub(crate) ty: ResourceType,
    pub(crate) name: String,
}

/// What the state machine wants after an input.
#[derive(Debug, Default)]
pub(crate) struct Changes {
    pub(crate) watch: Vec<WatchKey>,
    pub(crate) unwatch: Vec<WatchKey>,
    /// A new configuration, or a channel-wide error, to publish.
    pub(crate) config: Option<Result<Rc<XdsConfig>, String>>,
}

/// The dependency state of one channel.
pub(crate) struct Dependencies {
    listener_name: String,
    authority: String,
    listener: Option<Answer<Listener>>,
    routes: BTreeMap<String, Answer<RouteConfiguration>>,
    clusters: BTreeMap<String, Answer<Cluster>>,
    endpoints: BTreeMap<String, Answer<ClusterLoadAssignment>>,
    watching: BTreeSet<WatchKey>,
    published: Option<Result<Rc<XdsConfig>, String>>,
    /// Clusters subscribed at call time.
    dynamic: BTreeSet<String>,
}

impl Dependencies {
    /// The dependencies of a channel whose listener is `listener_name` and
    /// whose authority (for virtual host matching) is `authority`.
    pub(crate) fn new(listener_name: &str, authority: &str) -> Self {
        Dependencies {
            listener_name: listener_name.to_owned(),
            authority: authority.to_owned(),
            listener: None,
            routes: BTreeMap::new(),
            clusters: BTreeMap::new(),
            endpoints: BTreeMap::new(),
            watching: BTreeSet::new(),
            published: None,
            dynamic: BTreeSet::new(),
        }
    }

    /// The first changes: the listener watch.
    pub(crate) fn start(&mut self) -> Changes {
        self.recompute()
    }

    pub(crate) fn on_listener(&mut self, name: &str, a: Answer<Listener>) -> Changes {
        if name == self.listener_name {
            self.listener = Some(a);
        }
        self.recompute()
    }

    pub(crate) fn on_route(&mut self, name: &str, a: Answer<RouteConfiguration>) -> Changes {
        self.routes.insert(name.to_owned(), a);
        self.recompute()
    }

    pub(crate) fn on_cluster(&mut self, name: &str, a: Answer<Cluster>) -> Changes {
        self.clusters.insert(name.to_owned(), a);
        self.recompute()
    }

    pub(crate) fn on_endpoints(&mut self, name: &str, a: Answer<ClusterLoadAssignment>) -> Changes {
        self.endpoints.insert(name.to_owned(), a);
        self.recompute()
    }

    /// Walks from the listener down, collecting the watches needed and the
    /// configuration if everything has an answer.
    fn recompute(&mut self) -> Changes {
        let mut want = BTreeSet::new();
        let config = self.walk(&mut want);

        let mut changes = Changes::default();
        for k in want.difference(&self.watching) {
            changes.watch.push(k.clone());
        }
        for k in self.watching.difference(&want) {
            changes.unwatch.push(k.clone());
            // Forget answers for resources no longer watched, so a later
            // watch starts fresh.
            match k.ty {
                ResourceType::RouteConfiguration => {
                    self.routes.remove(&k.name);
                }
                ResourceType::Cluster => {
                    self.clusters.remove(&k.name);
                }
                ResourceType::ClusterLoadAssignment => {
                    self.endpoints.remove(&k.name);
                }
                _ => {} // coverage: unreachable (the listener is always wanted, so never unwatched)
            }
        }
        self.watching = want;

        if let Some(config) = config
            && self.published.as_ref() != Some(&config)
        {
            self.published = Some(config.clone());
            changes.config = Some(config);
        }
        changes
    }

    /// `None` while something is still unanswered.
    fn walk(&self, want: &mut BTreeSet<WatchKey>) -> Option<Result<Rc<XdsConfig>, String>> {
        want.insert(WatchKey {
            ty: ResourceType::Listener,
            name: self.listener_name.clone(),
        });
        let listener = match self.listener.as_ref()?.result("listener") {
            Ok(l) => l,
            Err(e) => return Some(Err(format!("{:?}: {e}", self.listener_name))),
        };
        let route_config = match &listener.http_connection_manager.route_config {
            RouteSource::Inline(rc) => Rc::new(rc.clone()),
            RouteSource::Rds(name) => {
                want.insert(WatchKey {
                    ty: ResourceType::RouteConfiguration,
                    name: name.clone(),
                });
                match self.routes.get(name)?.result("route configuration") {
                    Ok(rc) => rc,
                    Err(e) => return Some(Err(format!("{name:?}: {e}"))),
                }
            }
        };
        let Some(vh_index) = route_config
            .find_virtual_host(&self.authority)
            .and_then(|vh| {
                route_config
                    .virtual_hosts
                    .iter()
                    .position(|v| std::ptr::eq(v, vh))
            })
        else {
            return Some(Err(format!(
                "no virtual host in {:?} matches {:?}",
                route_config.name, self.authority
            )));
        };

        // The clusters the virtual host's routes name.
        let mut roots = BTreeSet::new();
        for route in &route_config.virtual_hosts[vh_index].routes {
            if let RouteAction::Forward(f) = &route.action {
                match &f.clusters {
                    ClusterTarget::Cluster(c) => {
                        roots.insert(c.clone());
                    }
                    ClusterTarget::Weighted(ws) => {
                        roots.extend(ws.iter().map(|w| w.name.clone()));
                    }
                    // Clusters a plugin (RLS) picks are not known ahead.
                    ClusterTarget::Plugin(_) => {}
                }
            }
        }

        let mut clusters = BTreeMap::new();
        let mut complete = true;
        for root in &roots {
            complete &= self.walk_cluster(
                root,
                0,
                &mut Vec::new(),
                &mut BTreeSet::new(),
                want,
                &mut clusters,
            );
        }
        if !complete {
            return None;
        }
        // Clusters subscribed at call time (RLS targets, gRFC A74) are
        // watched too, but don't hold the configuration back: each joins it
        // once everything under it has an answer.
        for name in &self.dynamic {
            let mut with = clusters.clone();
            if self.walk_cluster(
                name,
                0,
                &mut Vec::new(),
                &mut BTreeSet::new(),
                want,
                &mut with,
            ) {
                clusters = with;
            }
        }
        Some(Ok(Rc::new(XdsConfig {
            listener,
            route_config,
            virtual_host: vh_index,
            clusters,
            dynamic_clusters: self.dynamic.clone(),
        })))
    }

    /// The clusters subscribed at call time changed.
    pub(crate) fn set_dynamic(&mut self, names: BTreeSet<String>) -> Changes {
        self.dynamic = names;
        self.recompute()
    }

    /// Adds `name` and what is under it to `out`. Returns false while some
    /// of it is unanswered.
    fn walk_cluster(
        &self,
        name: &str,
        depth: usize,
        stack: &mut Vec<String>,
        cyclic: &mut BTreeSet<String>,
        want: &mut BTreeSet<WatchKey>,
        out: &mut BTreeMap<String, Result<ClusterConfig, String>>,
    ) -> bool {
        if out.contains_key(name) {
            return true;
        }
        want.insert(WatchKey {
            ty: ResourceType::Cluster,
            name: name.to_owned(),
        });
        let Some(answer) = self.clusters.get(name) else {
            return false;
        };
        let cluster = match answer.result("cluster") {
            Ok(c) => c,
            Err(e) => {
                out.insert(name.to_owned(), Err(e));
                return true;
            }
        };
        match &cluster.kind {
            ClusterKind::Eds { service_name } => {
                let eds_name = service_name.clone().unwrap_or_else(|| name.to_owned());
                want.insert(WatchKey {
                    ty: ResourceType::ClusterLoadAssignment,
                    name: eds_name.clone(),
                });
                let Some(answer) = self.endpoints.get(&eds_name) else {
                    return false;
                };
                out.insert(
                    name.to_owned(),
                    Ok(ClusterConfig {
                        cluster,
                        children: ClusterChildren::Endpoints(answer.result("endpoints")),
                    }),
                );
                true
            }
            ClusterKind::LogicalDns { host, port } => {
                out.insert(
                    name.to_owned(),
                    Ok(ClusterConfig {
                        children: ClusterChildren::Dns {
                            host: host.clone(),
                            port: *port,
                        },
                        cluster,
                    }),
                );
                true
            }
            ClusterKind::Aggregate { clusters: children } => {
                if depth >= MAX_AGGREGATE_DEPTH {
                    out.insert(
                        name.to_owned(),
                        Err(format!(
                            "aggregate clusters nest more than {MAX_AGGREGATE_DEPTH} deep"
                        )),
                    );
                    return true;
                }
                if let Some(pos) = stack.iter().position(|s| s == name) {
                    // The cluster that starts the cycle fails when its own
                    // walk ends.
                    cyclic.insert(stack[pos].clone());
                    return true;
                }
                stack.push(name.to_owned());
                let mut complete = true;
                for child in children {
                    complete &= self.walk_cluster(child, depth + 1, stack, cyclic, want, out);
                }
                stack.pop();
                if !complete {
                    return false;
                }
                if cyclic.remove(name) {
                    out.insert(name.to_owned(), Err("aggregate cluster cycle".to_owned()));
                    return true;
                }
                // The leaves, in priority order, each once.
                let mut leaves = Vec::new();
                let mut seen = BTreeSet::new();
                collect_leaves(children, out, &mut leaves, &mut seen);
                let children = if leaves.is_empty() {
                    Err(format!(
                        "aggregate cluster {name:?} has no usable leaf cluster"
                    ))
                } else {
                    Ok(ClusterChildren::Aggregate(leaves))
                };
                out.insert(
                    name.to_owned(),
                    children.map(|children| ClusterConfig { cluster, children }),
                );
                true
            }
        }
    }
}

fn collect_leaves(
    children: &[String],
    out: &BTreeMap<String, Result<ClusterConfig, String>>,
    leaves: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    for child in children {
        match out.get(child) {
            Some(Ok(ClusterConfig {
                children: ClusterChildren::Aggregate(grand),
                ..
            })) => {
                for g in grand {
                    if seen.insert(g.clone()) {
                        leaves.push(g.clone());
                    }
                }
            }
            Some(Ok(_)) if seen.insert(child.clone()) => leaves.push(child.clone()),
            // Failed children are left out.
            _ => {}
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
