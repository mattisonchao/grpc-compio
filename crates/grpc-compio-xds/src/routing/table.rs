use std::rc::Rc;
use std::time::Duration;

use grpc_compio::{Code, Status};

use super::xxhash::xxh64;
use super::{CallHeaders, visible_header};
use crate::config::XdsConfig;
use crate::resource::filter::{FilterOverride, HttpFilterConfig};
use crate::resource::route::{
    ClusterTarget, HashPolicyKind, RetryPolicy, Route, RouteAction, VirtualHost,
};

/// The prefix of cluster manager children for plain clusters.
pub const CLUSTER_PREFIX: &str = "cluster:";

/// The prefix of cluster manager children for cluster specifier plugins.
pub const PLUGIN_PREFIX: &str = "cluster_specifier_plugin:";

/// Where a call goes and how.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RouteResult {
    /// The cluster manager child: `cluster:<name>` or
    /// `cluster_specifier_plugin:<name>`.
    pub child: Rc<str>,
    /// The call's timeout, if the route or listener sets one. The channel
    /// uses the smaller of it and the call's own deadline.
    pub timeout: Option<Duration>,
    /// The retry policy.
    pub retry_policy: Option<RetryPolicy>,
    /// The request hash for ring hash.
    pub hash: u64,
    /// The HTTP filters the call runs through before the router, by
    /// instance name, with their config after the route's overrides.
    pub filters: Vec<(Rc<str>, HttpFilterConfig)>,
    /// Whether each attempt names the hostname of the endpoint it goes to
    /// as its `:authority` (the route's `auto_host_rewrite`, gRFC A81).
    pub auto_host_rewrite: bool,
    /// Holds the cluster for the call; the call keeps it until it ends.
    /// `None` only for children the table does not know.
    pub cluster_ref: Option<ClusterRef>,
}

/// The routes of one configuration, ready to route calls.
#[derive(Debug, Clone)]
pub struct RouteTable {
    config: Rc<XdsConfig>,
    default_timeout: Option<Duration>,
    /// A token per cluster manager child; each routed call holds one.
    tokens: std::collections::BTreeMap<Rc<str>, Rc<ChildToken>>,
}

/// Wakes the resolver when a retained child's last call ends.
#[derive(Debug, Default)]
pub(crate) struct Released {
    pub(crate) fired: std::cell::Cell<bool>,
    pub(crate) waker: std::cell::RefCell<Option<std::task::Waker>>,
}

impl Released {
    fn fire(&self) {
        self.fired.set(true);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }
}

/// Held by the route table and by the calls routed to one child. When a
/// child leaves the routes, the resolver keeps it while calls still hold
/// its token (gRFC A28), and is told when the last one ends.
#[derive(Debug)]
pub(crate) struct ChildToken {
    pub(crate) child: Rc<str>,
    pub(crate) retained_by: std::cell::RefCell<Option<Rc<Released>>>,
}

impl Drop for ChildToken {
    fn drop(&mut self) {
        if let Some(r) = self.retained_by.borrow_mut().take() {
            r.fire();
        }
    }
}

/// Keeps the cluster a call was routed to alive in the channel's cluster
/// manager until the call ends. Calls hold it for their lifetime.
#[derive(Debug, Clone)]
pub struct ClusterRef(Rc<ChildToken>);

impl ClusterRef {
    /// The cluster manager child it holds.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn child(&self) -> &str {
        &self.0.child
    }
}

impl PartialEq for ClusterRef {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

impl RouteTable {
    /// The routes of `config`'s chosen virtual host.
    pub fn new(config: Rc<XdsConfig>) -> Self {
        let default_timeout = config
            .listener
            .http_connection_manager
            .max_stream_duration
            .filter(|d| !d.is_zero());
        let mut table = RouteTable {
            config,
            default_timeout,
            tokens: std::collections::BTreeMap::new(),
        };
        table.tokens = table
            .children()
            .into_iter()
            .map(|c| {
                let token = Rc::new(ChildToken {
                    child: c.clone(),
                    retained_by: std::cell::RefCell::new(None),
                });
                (c, token)
            })
            .collect();
        table
    }

    /// The token of each child, for the resolver.
    pub(crate) fn tokens(&self) -> impl Iterator<Item = &Rc<ChildToken>> {
        self.tokens.values()
    }

    /// The configuration.
    #[cfg_attr(not(any(test, feature = "gcp-authn")), allow(dead_code))]
    pub fn config(&self) -> &Rc<XdsConfig> {
        &self.config
    }

    fn virtual_host(&self) -> &VirtualHost {
        self.config.virtual_host()
    }

    /// Every cluster manager child a call may be routed to.
    pub fn children(&self) -> Vec<Rc<str>> {
        let mut out: Vec<Rc<str>> = Vec::new();
        for r in &self.virtual_host().routes {
            if let RouteAction::Forward(f) = &r.action {
                match &f.clusters {
                    ClusterTarget::Cluster(c) => out.push(format!("{CLUSTER_PREFIX}{c}").into()),
                    ClusterTarget::Weighted(ws) => out.extend(
                        ws.iter()
                            .map(|w| Rc::from(format!("{CLUSTER_PREFIX}{}", w.name))),
                    ),
                    ClusterTarget::Plugin(p) => out.push(format!("{PLUGIN_PREFIX}{p}").into()),
                }
            }
        }
        out.sort();
        out.dedup();
        out
    }

    /// The channel's service config: `xds_cluster_manager_experimental` with
    /// a `cds_experimental` child per cluster the routes name. Cluster
    /// specifier plugin children are added by the plugin's own policy (RLS)
    /// and are left out here.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn service_config_json(&self) -> serde_json::Value {
        let mut children = serde_json::Map::new();
        for child in self.children() {
            if let Some(cluster) = child.strip_prefix(CLUSTER_PREFIX) {
                children.insert(
                    child.to_string(),
                    serde_json::json!({"childPolicy": [{"cds_experimental": {"cluster": cluster}}]}),
                );
            }
        }
        serde_json::json!({
            "loadBalancingConfig": [{"xds_cluster_manager_experimental": {"children": children}}]
        })
    }

    /// Routes a call to `path` (`/package.Service/Method`). `random` gives
    /// random numbers (for runtime fractions, weighted clusters and calls
    /// without a hash); `channel_id` identifies the channel for hash
    /// policies that hash it.
    pub fn route(
        &self,
        path: &str,
        headers: &dyn CallHeaders,
        channel_id: u64,
        random: &mut dyn FnMut() -> u64,
    ) -> Result<RouteResult, Status> {
        let route = self
            .virtual_host()
            .routes
            .iter()
            .find(|r| matches(r, path, headers, random))
            .ok_or_else(|| {
                Status::new(Code::Unavailable, format!("no xDS route matches {path}"))
            })?;
        let action = match &route.action {
            RouteAction::Forward(f) => f,
            _ => {
                return Err(Status::new(
                    Code::Unavailable,
                    "the matching xDS route is not a forwarding route",
                ));
            }
        };
        let mut weighted_choice = None;
        let child: Rc<str> = match &action.clusters {
            ClusterTarget::Cluster(c) => format!("{CLUSTER_PREFIX}{c}").into(),
            ClusterTarget::Plugin(p) => format!("{PLUGIN_PREFIX}{p}").into(),
            ClusterTarget::Weighted(ws) => {
                let total: u64 = ws.iter().map(|w| u64::from(w.weight)).sum();
                let mut pick = random() % total;
                let mut chosen = &ws[ws.len() - 1].name;
                for w in ws {
                    if pick < u64::from(w.weight) {
                        chosen = &w.name;
                        break;
                    }
                    pick -= u64::from(w.weight);
                }
                weighted_choice = Some(chosen.as_str());
                format!("{CLUSTER_PREFIX}{chosen}").into()
            }
        };

        // Each filter's config: the most specific override (weighted
        // cluster, route, virtual host), else the listener's.
        let vh = self.virtual_host();
        let mut filters = Vec::new();
        for f in &self.config.listener.http_connection_manager.http_filters {
            if f.config.is_terminal() {
                continue;
            }
            let over = weighted_choice
                .and_then(|c| action.cluster_filter_overrides.get(c))
                .and_then(|o| o.get(&f.name))
                .or_else(|| action.filter_overrides.get(&f.name))
                .or_else(|| vh.filter_overrides.get(&f.name));
            match over {
                Some(FilterOverride::Disabled) => {}
                Some(FilterOverride::Config(c)) => {
                    filters.push((Rc::from(f.name.as_str()), c.clone()))
                }
                None => filters.push((Rc::from(f.name.as_str()), f.config.clone())),
            }
        }
        let timeout = action
            .grpc_timeout_header_max
            .or(action.max_stream_duration)
            .or(self.default_timeout)
            .filter(|d| !d.is_zero());

        let mut hash: Option<u64> = None;
        for policy in &action.hash_policies {
            let h = match &policy.kind {
                HashPolicyKind::Header { name, rewrite } => visible_header(headers, name)
                    .map(|v| match rewrite {
                        Some(rw) => rw.apply(&v),
                        None => v,
                    })
                    .map(|v| xxh64(v.as_bytes(), 0)),
                HashPolicyKind::ChannelId => Some(channel_id),
            };
            let Some(h) = h else { continue };
            hash = Some(match hash {
                Some(prev) => prev.rotate_left(1) ^ h,
                None => h,
            });
            if policy.terminal {
                break;
            }
        }
        Ok(RouteResult {
            timeout,
            retry_policy: action.retry_policy.clone(),
            hash: hash.unwrap_or_else(&mut *random),
            filters,
            auto_host_rewrite: action.auto_host_rewrite,
            cluster_ref: self.tokens.get(&child).cloned().map(ClusterRef),
            child,
        })
    }
}

pub(super) fn matches(
    route: &Route,
    path: &str,
    headers: &dyn CallHeaders,
    random: &mut dyn FnMut() -> u64,
) -> bool {
    let m = &route.matcher;
    if !m.matches_path(path) {
        return false;
    }
    if !m
        .headers
        .iter()
        .all(|h| h.matches(visible_header(headers, &h.name).as_deref()))
    {
        return false;
    }
    match m.fraction_per_million {
        Some(f) => random() % 1_000_000 < u64::from(f),
        None => true,
    }
}
