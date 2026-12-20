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
pub(crate) mod tests {
    use super::*;
    use crate::resource::cluster::{ClusterKind, LbPolicy};
    use crate::resource::endpoint::ClusterLoadAssignment;
    use crate::resource::listener::{HttpConnectionManager, HttpFilter, HttpFilterConfig};
    use crate::resource::matcher::HeaderMatcher;
    use crate::resource::route::{
        ForwardAction, PathMatch, Route, RouteMatch, VirtualHost, WeightedCluster,
    };

    pub(crate) fn listener(name: &str, route: RouteSource) -> Rc<Listener> {
        Rc::new(Listener {
            name: name.into(),
            http_connection_manager: HttpConnectionManager {
                route_config: route,
                http_filters: vec![HttpFilter {
                    name: "router".into(),
                    config: HttpFilterConfig::Router,
                }],
                max_stream_duration: None,
            },
        })
    }

    pub(crate) fn forward(clusters: ClusterTarget) -> RouteAction {
        RouteAction::Forward(ForwardAction {
            clusters,
            max_stream_duration: None,
            grpc_timeout_header_max: None,
            retry_policy: None,
            hash_policies: vec![],
            filter_overrides: Default::default(),
            cluster_filter_overrides: Default::default(),
            auto_host_rewrite: false,
        })
    }

    pub(crate) fn prefix_route(prefix: &str, action: RouteAction) -> Route {
        Route {
            matcher: RouteMatch {
                path: PathMatch::Prefix(prefix.into()),
                case_sensitive: true,
                headers: Vec::<HeaderMatcher>::new(),
                fraction_per_million: None,
            },
            action,
            non_forwarding_action: false,
            filter_overrides: Default::default(),
        }
    }

    pub(crate) fn route_config(
        name: &str,
        vhosts: Vec<(&[&str], Vec<Route>)>,
    ) -> Rc<RouteConfiguration> {
        Rc::new(RouteConfiguration {
            name: name.into(),
            virtual_hosts: vhosts
                .into_iter()
                .enumerate()
                .map(|(i, (domains, routes))| VirtualHost {
                    name: format!("vh{i}"),
                    domains: domains.iter().map(|d| d.to_string()).collect(),
                    routes,
                    retry_policy: None,
                    filter_overrides: Default::default(),
                })
                .collect(),
            cluster_specifier_plugins: BTreeMap::new(),
        })
    }

    pub(crate) fn cluster(name: &str, kind: ClusterKind) -> Rc<Cluster> {
        Rc::new(Cluster {
            name: name.into(),
            kind,
            lb_policy: LbPolicy::RoundRobin,
            max_concurrent_requests: 1024,
            outlier_detection: None,
            upstream_tls: None,
            http_connect: false,
            metadata: Default::default(),
            lrs_to_self: false,
            lrs_report_endpoint_metrics: Default::default(),
            override_host_status: vec![
                crate::resource::endpoint::HealthStatus::Unknown,
                crate::resource::endpoint::HealthStatus::Healthy,
            ],
            telemetry_labels: BTreeMap::new(),
        })
    }

    pub(crate) fn eds(name: &str) -> Rc<Cluster> {
        cluster(name, ClusterKind::Eds { service_name: None })
    }

    pub(crate) fn cla(name: &str) -> Rc<ClusterLoadAssignment> {
        Rc::new(ClusterLoadAssignment {
            cluster_name: name.into(),
            priorities: vec![],
            drop_overloads: vec![],
        })
    }

    fn key(ty: ResourceType, name: &str) -> WatchKey {
        WatchKey {
            ty,
            name: name.into(),
        }
    }

    const L: ResourceType = ResourceType::Listener;
    const R: ResourceType = ResourceType::RouteConfiguration;
    const C: ResourceType = ResourceType::Cluster;
    const E: ResourceType = ResourceType::ClusterLoadAssignment;

    #[test]
    fn full_chain() {
        let mut d = Dependencies::new("lis", "svc.example.com");
        let ch = d.start();
        assert_eq!(ch.watch, vec![key(L, "lis")]);
        assert!(ch.config.is_none());

        let ch = d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Rds("rc".into()))),
        );
        assert_eq!(ch.watch, vec![key(R, "rc")]);
        assert!(ch.config.is_none());

        let rc = route_config(
            "rc",
            vec![
                (
                    &["other.com"],
                    vec![prefix_route(
                        "/",
                        forward(ClusterTarget::Cluster("x".into())),
                    )],
                ),
                (
                    &["*.example.com"],
                    vec![
                        prefix_route("/a", forward(ClusterTarget::Cluster("c1".into()))),
                        prefix_route(
                            "/",
                            forward(ClusterTarget::Weighted(vec![
                                WeightedCluster {
                                    name: "c1".into(),
                                    weight: 1,
                                },
                                WeightedCluster {
                                    name: "c2".into(),
                                    weight: 3,
                                },
                            ])),
                        ),
                    ],
                ),
            ],
        );
        let ch = d.on_route("rc", Answer::Data(rc));
        assert_eq!(ch.watch, vec![key(C, "c1"), key(C, "c2")]);

        let ch = d.on_cluster("c1", Answer::Data(eds("c1")));
        assert_eq!(ch.watch, vec![key(E, "c1")]);
        let ch = d.on_cluster(
            "c2",
            Answer::Data(cluster(
                "c2",
                ClusterKind::Eds {
                    service_name: Some("svc2".into()),
                },
            )),
        );
        assert_eq!(ch.watch, vec![key(E, "svc2")]);
        let ch = d.on_endpoints("c1", Answer::Data(cla("c1")));
        assert!(ch.config.is_none());
        let ch = d.on_endpoints("svc2", Answer::DoesNotExist);
        let config = ch.config.unwrap().unwrap();
        assert_eq!(config.virtual_host().name, "vh1");
        assert_eq!(config.clusters.len(), 2);
        assert!(matches!(
            &config.clusters["c1"],
            Ok(ClusterConfig {
                children: ClusterChildren::Endpoints(Ok(_)),
                ..
            })
        ));
        assert!(matches!(
            &config.clusters["c2"],
            Ok(ClusterConfig { children: ClusterChildren::Endpoints(Err(e)), .. }) if e.contains("does not exist")
        ));

        // The same answer again publishes nothing.
        let ch = d.on_endpoints("c1", Answer::Data(cla("c1")));
        assert!(ch.config.is_none() && ch.watch.is_empty() && ch.unwatch.is_empty());

        // The route stops naming c2: its watches go.
        let rc = route_config(
            "rc",
            vec![(
                &["*"],
                vec![prefix_route(
                    "/",
                    forward(ClusterTarget::Cluster("c1".into())),
                )],
            )],
        );
        let ch = d.on_route("rc", Answer::Data(rc));
        assert_eq!(ch.unwatch, vec![key(C, "c2"), key(E, "svc2")]);
        let config = ch.config.unwrap().unwrap();
        assert_eq!(config.clusters.keys().collect::<Vec<_>>(), vec!["c1"]);
    }

    #[test]
    fn inline_routes_and_channel_errors() {
        let mut d = Dependencies::new("lis", "a.com");
        d.start();
        let rc = route_config("inline", vec![(&["b.com"], vec![])]);
        let ch = d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Inline((*rc).clone()))),
        );
        assert!(ch.watch.is_empty());
        assert!(ch.config.unwrap().unwrap_err().contains("no virtual host"));

        let ch = d.on_listener("lis", Answer::DoesNotExist);
        assert!(
            ch.config
                .unwrap()
                .unwrap_err()
                .contains("listener does not exist")
        );

        let ch = d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Rds("rc".into()))),
        );
        assert!(ch.config.is_none());
        let ch = d.on_route("rc", Answer::Error("bad route".into()));
        assert!(ch.config.unwrap().unwrap_err().contains("bad route"));

        // Switching to another RDS name drops the old watch.
        let ch = d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Rds("rc2".into()))),
        );
        assert_eq!(ch.watch, vec![key(R, "rc2")]);
        assert_eq!(ch.unwatch, vec![key(R, "rc")]);

        // A virtual host without routes needs no clusters.
        let ch = d.on_route(
            "rc2",
            Answer::Data(route_config("rc2", vec![(&["*"], vec![])])),
        );
        assert!(ch.config.unwrap().unwrap().clusters.is_empty());
    }

    #[test]
    fn aggregate_clusters() {
        let mut d = Dependencies::new("lis", "a.com");
        d.start();
        d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Rds("rc".into()))),
        );
        d.on_route(
            "rc",
            Answer::Data(route_config(
                "rc",
                vec![(
                    &["*"],
                    vec![prefix_route(
                        "/",
                        forward(ClusterTarget::Cluster("agg".into())),
                    )],
                )],
            )),
        );
        let agg = |name: &str, children: &[&str]| {
            cluster(
                name,
                ClusterKind::Aggregate {
                    clusters: children.iter().map(|s| s.to_string()).collect(),
                },
            )
        };
        let ch = d.on_cluster("agg", Answer::Data(agg("agg", &["inner", "dns", "e1"])));
        assert_eq!(ch.watch, vec![key(C, "dns"), key(C, "e1"), key(C, "inner")]);
        d.on_cluster("inner", Answer::Data(agg("inner", &["e1", "e2"])));
        d.on_cluster(
            "dns",
            Answer::Data(cluster(
                "dns",
                ClusterKind::LogicalDns {
                    host: "h".into(),
                    port: 1,
                },
            )),
        );
        d.on_cluster("e1", Answer::Data(eds("e1")));
        let ch = d.on_cluster("e2", Answer::Error("bad".into()));
        assert!(ch.config.is_none());
        let ch = d.on_endpoints("e1", Answer::Data(cla("e1")));
        let config = ch.config.unwrap().unwrap();
        match &config.clusters["agg"] {
            Ok(ClusterConfig {
                children: ClusterChildren::Aggregate(leaves),
                ..
            }) => assert_eq!(leaves, &["e1", "dns"]),
            other => panic!("{other:?}"),
        }
        assert!(config.clusters["e2"].is_err());
        assert!(matches!(
            &config.clusters["dns"],
            Ok(ClusterConfig {
                children: ClusterChildren::Dns { .. },
                ..
            })
        ));

        // A cycle fails only the clusters in it.
        let ch = d.on_cluster("inner", Answer::Data(agg("inner", &["agg"])));
        let config = ch.config.unwrap().unwrap();
        assert_eq!(
            config.clusters["agg"].as_ref().unwrap_err(),
            "aggregate cluster cycle"
        );
        assert!(
            config.clusters["inner"]
                .as_ref()
                .unwrap_err()
                .contains("no usable leaf")
        );
    }

    /// A dependency state at a route config that sends `/a` to `c1` and
    /// everything else to `c2`, with both clusters still unanswered.
    fn two_clusters() -> Dependencies {
        let mut d = Dependencies::new("lis", "a.com");
        d.start();
        d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Rds("rc".into()))),
        );
        d.on_route(
            "rc",
            Answer::Data(route_config(
                "rc",
                vec![(
                    &["*"],
                    vec![
                        prefix_route("/a", forward(ClusterTarget::Cluster("c1".into()))),
                        prefix_route("/", forward(ClusterTarget::Cluster("c2".into()))),
                    ],
                )],
            )),
        );
        d
    }

    fn with_service(name: &str, service: &str) -> Rc<Cluster> {
        cluster(
            name,
            ClusterKind::Eds {
                service_name: Some(service.into()),
            },
        )
    }

    #[test]
    fn clusters_sharing_an_eds_service_watch_it_once() {
        let mut d = two_clusters();
        let ch = d.on_cluster("c1", Answer::Data(with_service("c1", "shared")));
        assert_eq!(ch.watch, vec![key(E, "shared")]);
        let ch = d.on_cluster("c2", Answer::Data(with_service("c2", "shared")));
        assert!(ch.watch.is_empty());
        let ch = d.on_endpoints("shared", Answer::Data(cla("shared")));
        let config = ch.config.unwrap().unwrap();
        for c in ["c1", "c2"] {
            assert!(matches!(
                &config.clusters[c],
                Ok(ClusterConfig {
                    children: ClusterChildren::Endpoints(Ok(_)),
                    ..
                })
            ));
        }
        // One cluster moves away: the shared watch stays for the other.
        let ch = d.on_cluster("c1", Answer::Data(with_service("c1", "own")));
        assert_eq!(ch.watch, vec![key(E, "own")]);
        assert!(ch.unwatch.is_empty());
        assert!(ch.config.is_none(), "waits for the new endpoints");
    }

    #[test]
    fn a_cluster_changing_type_changes_its_watches() {
        let mut d = two_clusters();
        d.on_cluster("c1", Answer::Data(eds("c1")));
        d.on_cluster("c2", Answer::Data(eds("c2")));
        d.on_endpoints("c1", Answer::Data(cla("c1")));
        assert!(
            d.on_endpoints("c2", Answer::Data(cla("c2")))
                .config
                .is_some()
        );

        // EDS to LOGICAL_DNS: no more endpoint watch, complete at once.
        let dns = cluster(
            "c1",
            ClusterKind::LogicalDns {
                host: "h".into(),
                port: 1,
            },
        );
        let ch = d.on_cluster("c1", Answer::Data(dns));
        assert_eq!(ch.unwatch, vec![key(E, "c1")]);
        let config = ch.config.unwrap().unwrap();
        assert!(matches!(
            &config.clusters["c1"],
            Ok(ClusterConfig {
                children: ClusterChildren::Dns { .. },
                ..
            })
        ));

        // LOGICAL_DNS to aggregate over a new cluster: waits for it.
        let agg = cluster(
            "c1",
            ClusterKind::Aggregate {
                clusters: vec!["c3".into()],
            },
        );
        let ch = d.on_cluster("c1", Answer::Data(agg));
        assert_eq!(ch.watch, vec![key(C, "c3")]);
        assert!(ch.config.is_none());
        let ch = d.on_cluster("c3", Answer::Data(eds("c3")));
        assert_eq!(ch.watch, vec![key(E, "c3")]);
        let ch = d.on_endpoints("c3", Answer::Data(cla("c3")));
        assert!(ch.config.unwrap().unwrap().clusters.contains_key("c3"));
    }

    #[test]
    fn a_cluster_routed_to_again_waits_for_a_fresh_answer() {
        let mut d = two_clusters();
        d.on_cluster("c1", Answer::Data(eds("c1")));
        d.on_cluster("c2", Answer::Data(eds("c2")));
        d.on_endpoints("c1", Answer::Data(cla("c1")));
        d.on_endpoints("c2", Answer::Data(cla("c2")));
        let only_c1 = route_config(
            "rc",
            vec![(
                &["*"],
                vec![prefix_route(
                    "/",
                    forward(ClusterTarget::Cluster("c1".into())),
                )],
            )],
        );
        let ch = d.on_route("rc", Answer::Data(only_c1));
        assert_eq!(ch.unwatch, vec![key(C, "c2"), key(E, "c2")]);
        // Back: the old answers are gone, so nothing is published until
        // the new watches answer (no stale data).
        let rc = route_config(
            "rc",
            vec![(
                &["*"],
                vec![
                    prefix_route("/a", forward(ClusterTarget::Cluster("c1".into()))),
                    prefix_route("/", forward(ClusterTarget::Cluster("c2".into()))),
                ],
            )],
        );
        let ch = d.on_route("rc", Answer::Data(rc));
        assert_eq!(ch.watch, vec![key(C, "c2")]);
        assert!(ch.config.is_none());
    }

    #[test]
    fn missing_endpoints_fail_only_their_cluster() {
        let mut d = two_clusters();
        d.on_cluster("c1", Answer::Data(eds("c1")));
        d.on_cluster("c2", Answer::Data(eds("c2")));
        d.on_endpoints("c1", Answer::Error("rejected: bad weights".into()));
        let config = d
            .on_endpoints("c2", Answer::Data(cla("c2")))
            .config
            .unwrap()
            .unwrap();
        assert!(matches!(
            &config.clusters["c1"],
            Ok(ClusterConfig { children: ClusterChildren::Endpoints(Err(e)), .. }) if e.contains("bad weights")
        ));
        let err = crate::cluster_tree::PriorityNamer::default()
            .build(&config, "c1", &BTreeMap::new())
            .unwrap_err();
        assert!(
            err.contains("c1: endpoints: rejected: bad weights"),
            "{err}"
        );
    }

    #[test]
    fn dynamic_clusters_join_without_holding_the_config_back() {
        let mut d = two_clusters();
        d.on_cluster("c1", Answer::Data(eds("c1")));
        d.on_cluster("c2", Answer::Data(eds("c2")));
        d.on_endpoints("c1", Answer::Data(cla("c1")));
        assert!(
            d.on_endpoints("c2", Answer::Data(cla("c2")))
                .config
                .is_some()
        );

        // An RLS target is subscribed: watched, but the configuration is
        // published at once, without it.
        let ch = d.set_dynamic(["rls-target".to_owned()].into());
        assert_eq!(ch.watch, vec![key(C, "rls-target")]);
        let config = ch.config.unwrap().unwrap();
        assert!(config.dynamic_clusters.contains("rls-target"));
        assert!(!config.clusters.contains_key("rls-target"));

        // Once its cluster and endpoints answer, it is in.
        let ch = d.on_cluster("rls-target", Answer::Data(eds("rls-target")));
        assert_eq!(ch.watch, vec![key(E, "rls-target")]);
        assert!(
            ch.config.is_none(),
            "nothing new until the endpoints answer"
        );
        let ch = d.on_endpoints("rls-target", Answer::Data(cla("rls-target")));
        assert!(
            ch.config
                .unwrap()
                .unwrap()
                .clusters
                .contains_key("rls-target")
        );

        // A cluster both routed to and subscribed stays watched when the
        // subscription goes.
        d.set_dynamic(["rls-target".to_owned(), "c1".to_owned()].into());
        let ch = d.set_dynamic(["c1".to_owned()].into());
        assert_eq!(ch.unwatch, vec![key(C, "rls-target"), key(E, "rls-target")]);
        let ch = d.set_dynamic(BTreeSet::new());
        assert!(ch.unwatch.is_empty());
        assert!(
            !ch.config
                .unwrap()
                .unwrap()
                .clusters
                .contains_key("rls-target")
        );
    }

    #[test]
    fn deep_aggregates_are_cut() {
        let mut d = Dependencies::new("lis", "a.com");
        d.start();
        d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Rds("rc".into()))),
        );
        d.on_route(
            "rc",
            Answer::Data(route_config(
                "rc",
                vec![(
                    &["*"],
                    vec![prefix_route(
                        "/",
                        forward(ClusterTarget::Cluster("a0".into())),
                    )],
                )],
            )),
        );
        let mut last = None;
        for i in 0..=MAX_AGGREGATE_DEPTH {
            let ch = d.on_cluster(
                &format!("a{i}"),
                Answer::Data(cluster(
                    &format!("a{i}"),
                    ClusterKind::Aggregate {
                        clusters: vec![format!("a{}", i + 1)],
                    },
                )),
            );
            last = ch.config;
        }
        let config = last.unwrap().unwrap();
        let deepest = format!("a{MAX_AGGREGATE_DEPTH}");
        assert!(
            config.clusters[&deepest]
                .as_ref()
                .unwrap_err()
                .contains("nest more than")
        );
        assert!(
            config.clusters["a0"]
                .as_ref()
                .unwrap_err()
                .contains("no usable leaf")
        );
    }

    /// An answer for another listener changes nothing.
    #[test]
    fn ignores_another_listener() {
        let mut d = Dependencies::new("lis", "a.com");
        d.start();
        let ch = d.on_listener(
            "other",
            Answer::Data(listener("other", RouteSource::Rds("rc".into()))),
        );
        assert!(ch.config.is_none() && ch.watch.is_empty() && ch.unwatch.is_empty());
    }

    /// Routes to a cluster specifier plugin, or that forward nothing, need
    /// no cluster up front.
    #[test]
    fn plugin_routes_need_no_clusters() {
        let mut d = Dependencies::new("lis", "a.com");
        d.start();
        let rc = route_config(
            "inline",
            vec![(
                &["*"],
                vec![
                    prefix_route("/nf/", RouteAction::NonForwarding),
                    prefix_route("/", forward(ClusterTarget::Plugin("rls".into()))),
                ],
            )],
        );
        let ch = d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Inline((*rc).clone()))),
        );
        assert!(ch.watch.is_empty());
        assert!(ch.config.unwrap().unwrap().clusters.is_empty());
    }

    /// A leaf under two aggregate children is listed once.
    #[test]
    fn a_leaf_shared_by_aggregate_children_is_listed_once() {
        let mut d = Dependencies::new("lis", "a.com");
        d.start();
        d.on_listener(
            "lis",
            Answer::Data(listener("lis", RouteSource::Rds("rc".into()))),
        );
        d.on_route(
            "rc",
            Answer::Data(route_config(
                "rc",
                vec![(
                    &["*"],
                    vec![prefix_route(
                        "/",
                        forward(ClusterTarget::Cluster("top".into())),
                    )],
                )],
            )),
        );
        let agg = |name: &str, children: &[&str]| {
            Answer::Data(cluster(
                name,
                ClusterKind::Aggregate {
                    clusters: children.iter().map(|s| s.to_string()).collect(),
                },
            ))
        };
        d.on_cluster("top", agg("top", &["a", "b"]));
        d.on_cluster("a", agg("a", &["e"]));
        d.on_cluster("b", agg("b", &["e"]));
        d.on_cluster("e", Answer::Data(eds("e")));
        let config = d
            .on_endpoints("e", Answer::Data(cla("e")))
            .config
            .unwrap()
            .unwrap();
        match &config.clusters["top"] {
            Ok(ClusterConfig {
                children: ClusterChildren::Aggregate(leaves),
                ..
            }) => assert_eq!(leaves, &["e"]),
            other => panic!("{other:?}"),
        }
    }
}
