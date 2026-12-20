//! RDS: route configurations ([gRFC A28] routing, [gRFC A31] timeouts,
//! [gRFC A37] cluster specifier plugins, [gRFC A42] hash policies, [gRFC A44]
//! retries).
//!
//! [gRFC A28]: https://github.com/grpc/proposal/blob/master/A28-xds-traffic-splitting-and-routing.md
//! [gRFC A31]: https://github.com/grpc/proposal/blob/master/A31-xds-timeout-support-and-config-selector.md
//! [gRFC A37]: https://github.com/grpc/proposal/blob/master/A37-xds-rls-cluster-specifier.md
//! [gRFC A42]: https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md
//! [gRFC A44]: https://github.com/grpc/proposal/blob/master/A44-xds-retry.md

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::Code;

use super::filter::FilterOverrides;
use super::matcher::{HeaderMatcher, Regex};
use super::{
    DecodeContext, VResult, ValidationError, bail, decode_msg, duration, extension_type,
    per_million,
};
use crate::pb::envoy::config::route::v3 as route_pb;

/// The cluster specifier plugin type gRPC supports: the route lookup
/// service (RLS).
pub const RLS_PLUGIN_TYPE: &str = "grpc.lookup.v1.RouteLookupClusterSpecifier";
#[cfg(test)]
const FILTER_CONFIG_TYPE: &str = "envoy.config.route.v3.FilterConfig";
const CHANNEL_ID_KEY: &str = "io.grpc.channel_id";

/// A validated route configuration.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RouteConfiguration {
    /// The resource name.
    pub name: String,
    /// The virtual hosts, in order.
    pub virtual_hosts: Vec<VirtualHost>,
    /// The cluster specifier plugins routes can name, by name.
    pub cluster_specifier_plugins: BTreeMap<String, ClusterSpecifierPlugin>,
}

impl RouteConfiguration {
    /// The virtual host for `authority`, by the domain matching rules: an
    /// exact domain wins over a suffix wildcard (`*.foo`), which wins over a
    /// prefix wildcard (`foo.*`), which wins over `*`. Among wildcards of
    /// one kind the longest wins. Matching ignores ASCII case.
    pub fn find_virtual_host(&self, authority: &str) -> Option<&VirtualHost> {
        let host = authority.to_ascii_lowercase();
        let mut best: Option<((u8, std::cmp::Reverse<usize>), &VirtualHost)> = None;
        for vh in &self.virtual_hosts {
            for domain in &vh.domains {
                let Some(rank) = domain_match(domain, &host) else {
                    continue;
                };
                let key = (rank, std::cmp::Reverse(domain.len()));
                if best.as_ref().is_none_or(|(k, _)| key < *k) {
                    best = Some((key, vh));
                }
            }
        }
        best.map(|(_, vh)| vh)
    }
}

/// How `domain` matches `host` (lower case): 0 exact, 1 suffix wildcard,
/// 2 prefix wildcard, 3 universal; `None` for no match.
fn domain_match(domain: &str, host: &str) -> Option<u8> {
    let domain = domain.to_ascii_lowercase();
    if domain == "*" {
        return Some(3);
    }
    if let Some(suffix) = domain.strip_prefix('*') {
        return (host.len() > suffix.len() && host.ends_with(suffix)).then_some(1);
    }
    if let Some(prefix) = domain.strip_suffix('*') {
        return (host.len() > prefix.len() && host.starts_with(prefix)).then_some(2);
    }
    (domain == host).then_some(0)
}

fn validate_domain(domain: &str) -> VResult<()> {
    if domain.is_empty() {
        bail!("empty domain");
    }
    let stars = domain.matches('*').count();
    let ok = stars == 0 || (stars == 1 && (domain.starts_with('*') || domain.ends_with('*')));
    if !ok {
        bail!("invalid domain pattern {domain:?}");
    }
    Ok(())
}

/// A virtual host.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct VirtualHost {
    /// Its name.
    pub name: String,
    /// The domains it serves, possibly with one leading or trailing `*`.
    pub domains: Vec<String>,
    /// The routes, in order; the first match wins.
    pub routes: Vec<Route>,
    /// The retry policy of routes that have none of their own.
    pub retry_policy: Option<RetryPolicy>,
    /// Per-filter overrides for its routes.
    pub filter_overrides: FilterOverrides,
}

/// A route.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Route {
    /// Which calls it takes.
    pub matcher: RouteMatch,
    /// What happens to them.
    pub action: RouteAction,
    /// Whether the action is a `non_forwarding_action`, the only one a
    /// server serves (gRFC A36).
    pub non_forwarding_action: bool,
    /// Per-filter overrides of the route (servers use them; forwarding
    /// actions have them too).
    pub filter_overrides: FilterOverrides,
}

/// Which calls a route takes.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RouteMatch {
    /// The path test.
    pub path: PathMatch,
    /// Whether prefix and path tests compare case. Defaults to `true`.
    pub case_sensitive: bool,
    /// Header tests; all must match.
    pub headers: Vec<HeaderMatcher>,
    /// The share of matching calls taken, in parts per million.
    pub fraction_per_million: Option<u32>,
}

impl RouteMatch {
    /// Whether `path` (such as `/pkg.Service/Method`) passes the path test.
    pub fn matches_path(&self, path: &str) -> bool {
        match &self.path {
            PathMatch::Regex(r) => r.is_match(path),
            PathMatch::Prefix(p) if self.case_sensitive => path.starts_with(p.as_str()),
            PathMatch::Prefix(p) => path
                .to_ascii_lowercase()
                .starts_with(&p.to_ascii_lowercase()),
            PathMatch::Path(p) if self.case_sensitive => path == p,
            PathMatch::Path(p) => path.eq_ignore_ascii_case(p),
        }
    }
}

/// A route's path test.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PathMatch {
    /// Starts with.
    Prefix(String),
    /// Equal to.
    Path(String),
    /// Matches the regex.
    Regex(Regex),
}

/// What a route does with a call.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
// Almost every route forwards, and a route is built once per configuration
// and read in place, so boxing the forwarding action would only add an
// indirection.
#[allow(clippy::large_enum_variant)]
pub enum RouteAction {
    /// Send it to a cluster.
    Forward(ForwardAction),
    /// The route has an action a client cannot carry out (redirect, direct
    /// response, filter or non-forwarding action): matching calls fail.
    NonForwarding,
}

/// Where a forwarding route sends calls, and how.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ForwardAction {
    /// The destination.
    pub clusters: ClusterTarget,
    /// The longest a call may take: `max_stream_duration`.
    pub max_stream_duration: Option<Duration>,
    /// A cap on the `grpc-timeout` a call carries:
    /// `grpc_timeout_header_max`. When set, it is used instead of
    /// [`max_stream_duration`](Self::max_stream_duration).
    pub grpc_timeout_header_max: Option<Duration>,
    /// The retry policy: the route's own, or its virtual host's.
    pub retry_policy: Option<RetryPolicy>,
    /// The hash policies for ring hash, in order.
    pub hash_policies: Vec<HashPolicy>,
    /// The route's per-filter overrides.
    pub filter_overrides: FilterOverrides,
    /// The per-filter overrides of each weighted cluster, by cluster.
    pub cluster_filter_overrides: BTreeMap<String, FilterOverrides>,
    /// Whether calls name the `:authority` of the endpoint they go to, its
    /// hostname from EDS: `auto_host_rewrite`, kept only from a server the
    /// bootstrap trusts (`trusted_xds_server`, gRFC A81).
    pub auto_host_rewrite: bool,
}

/// A route's destination.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClusterTarget {
    /// One cluster.
    Cluster(String),
    /// Clusters picked at random by weight. The weights add up to at
    /// least 1 and at most `u32::MAX`.
    Weighted(Vec<WeightedCluster>),
    /// A cluster specifier plugin of the route configuration, by name.
    Plugin(String),
}

/// One cluster of a weighted split.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WeightedCluster {
    /// The cluster.
    pub name: String,
    /// Its weight; never zero.
    pub weight: u32,
}

/// A retry policy ([gRFC A44]).
///
/// [gRFC A44]: https://github.com/grpc/proposal/blob/master/A44-xds-retry.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetryPolicy {
    /// The status codes that are retried. May be empty.
    pub retry_on: Vec<Code>,
    /// Attempts in total: `num_retries + 1`.
    pub max_attempts: u32,
    /// The first backoff. Defaults to 25 ms.
    pub initial_backoff: Duration,
    /// The longest backoff. Defaults to ten times the first.
    pub max_backoff: Duration,
}

/// A hash policy ([gRFC A42]).
///
/// [gRFC A42]: https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HashPolicy {
    /// What is hashed.
    pub kind: HashPolicyKind,
    /// Whether a hash from this policy ends the list.
    pub terminal: bool,
}

/// What a hash policy hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HashPolicyKind {
    /// A request header, lower case, maybe rewritten first.
    Header {
        /// The header.
        name: String,
        /// A rewrite of its value.
        rewrite: Option<RegexRewrite>,
    },
    /// The channel's own id (`io.grpc.channel_id`).
    ChannelId,
}

/// A regex replacement on a header value.
#[derive(Clone)]
pub struct RegexRewrite {
    pattern: String,
    re: regex::Regex,
    substitution: String,
}

impl RegexRewrite {
    /// The pattern.
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// The replacement; `\1` style groups as RE2 writes them.
    pub fn substitution(&self) -> &str {
        &self.substitution
    }

    /// `value` with every match replaced.
    pub fn apply(&self, value: &str) -> String {
        // RE2 writes groups as \1; the regex crate as ${1}.
        let mut sub = String::with_capacity(self.substitution.len());
        let mut chars = self.substitution.chars().peekable();
        while let Some(c) = chars.next() {
            match (c, chars.peek()) {
                ('\\', Some(d)) if d.is_ascii_digit() => {
                    sub.push_str(&format!("${{{d}}}"));
                    chars.next();
                }
                ('$', _) => sub.push_str("$$"),
                _ => sub.push(c),
            }
        }
        self.re.replace_all(value, sub.as_str()).into_owned()
    }
}

impl fmt::Debug for RegexRewrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegexRewrite")
            .field("pattern", &self.pattern)
            .field("substitution", &self.substitution)
            .finish()
    }
}

impl PartialEq for RegexRewrite {
    fn eq(&self, other: &Self) -> bool {
        self.pattern == other.pattern && self.substitution == other.substitution
    }
}

impl Eq for RegexRewrite {}

/// A cluster specifier plugin ([gRFC A37]).
///
/// [gRFC A37]: https://github.com/grpc/proposal/blob/master/A37-xds-rls-cluster-specifier.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClusterSpecifierPlugin {
    /// The config's type, such as [`RLS_PLUGIN_TYPE`].
    pub type_name: String,
    /// The serialized config.
    pub config: Bytes,
}

pub(crate) fn decode(
    bytes: &[u8],
    ctx: &DecodeContext,
) -> VResult<(String, VResult<RouteConfiguration>)> {
    let rc: route_pb::RouteConfiguration = decode_msg(bytes, "RouteConfiguration")?;
    let name = rc.name.clone();
    Ok((name, validate(rc, ctx)))
}

pub(crate) fn validate(
    rc: route_pb::RouteConfiguration,
    ctx: &DecodeContext,
) -> VResult<RouteConfiguration> {
    let mut plugins = BTreeMap::new();
    let mut ignored_plugins = BTreeSet::new();
    for (i, p) in rc.cluster_specifier_plugins.iter().enumerate() {
        let at = |e: ValidationError| e.at(format!("cluster_specifier_plugins[{i}]"));
        let ext = p
            .extension
            .as_ref()
            .ok_or_else(|| at(ValidationError::new("no extension")))?;
        let any = ext
            .typed_config
            .as_ref()
            .ok_or_else(|| at(ValidationError::new("no typed_config")))?;
        if plugins.contains_key(&ext.name) || ignored_plugins.contains(&ext.name) {
            return Err(at(ValidationError::new(format!(
                "duplicate plugin name {:?}",
                ext.name
            ))));
        }
        let (tn, bytes) = extension_type(any).map_err(at)?;
        match (tn.as_str(), bytes) {
            (RLS_PLUGIN_TYPE, Some(b)) => {
                plugins.insert(
                    ext.name.clone(),
                    ClusterSpecifierPlugin {
                        type_name: tn,
                        config: Bytes::copy_from_slice(b),
                    },
                );
            }
            _ if p.is_optional => {
                ignored_plugins.insert(ext.name.clone());
            }
            _ => {
                return Err(at(ValidationError::new(format!(
                    "unsupported plugin type {tn:?}"
                ))));
            }
        }
    }

    let mut virtual_hosts = Vec::with_capacity(rc.virtual_hosts.len());
    for (i, vh) in rc.virtual_hosts.into_iter().enumerate() {
        let at = format!("virtual_hosts[{i}] {:?}", vh.name);
        virtual_hosts
            .push(validate_vhost(vh, &plugins, &ignored_plugins, ctx).map_err(|e| e.at(at))?);
    }
    Ok(RouteConfiguration {
        name: rc.name,
        virtual_hosts,
        cluster_specifier_plugins: plugins,
    })
}

fn validate_vhost(
    vh: route_pb::VirtualHost,
    plugins: &BTreeMap<String, ClusterSpecifierPlugin>,
    ignored_plugins: &BTreeSet<String>,
    ctx: &DecodeContext,
) -> VResult<VirtualHost> {
    for d in &vh.domains {
        validate_domain(d)?;
    }
    let filter_overrides = super::filter::overrides(&vh.typed_per_filter_config, &ctx.experiments)?;
    let retry_policy = vh
        .retry_policy
        .as_ref()
        .map(validate_retry)
        .transpose()
        .map_err(|e| e.at("retry_policy"))?;
    let mut routes = Vec::with_capacity(vh.routes.len());
    for (i, r) in vh.routes.iter().enumerate() {
        let route = validate_route(r, retry_policy.as_ref(), plugins, ignored_plugins, ctx)
            .map_err(|e| e.at(format!("routes[{i}]")))?;
        routes.extend(route);
    }
    Ok(VirtualHost {
        name: vh.name,
        domains: vh.domains,
        routes,
        retry_policy,
        filter_overrides,
    })
}

/// A route, or `None` for a route the client skips (it uses features gRPC
/// ignores, such as query parameter matchers).
fn validate_route(
    r: &route_pb::Route,
    vhost_retry: Option<&RetryPolicy>,
    plugins: &BTreeMap<String, ClusterSpecifierPlugin>,
    ignored_plugins: &BTreeSet<String>,
    ctx: &DecodeContext,
) -> VResult<Option<Route>> {
    use route_pb::route::Action;
    use route_pb::route_match::PathSpecifier;
    let m = r
        .r#match
        .as_ref()
        .ok_or_else(|| ValidationError::new("no match"))?;
    let path = match &m.path_specifier {
        Some(PathSpecifier::Prefix(p)) => PathMatch::Prefix(p.clone()),
        Some(PathSpecifier::Path(p)) => PathMatch::Path(p.clone()),
        Some(PathSpecifier::SafeRegex(re)) => PathMatch::Regex(Regex::from_pb(re)?),
        Some(_) => return Ok(None),
        None => bail!("match has no path_specifier"),
    };
    if !m.query_parameters.is_empty() {
        return Ok(None);
    }
    let headers = m
        .headers
        .iter()
        .map(HeaderMatcher::from_pb)
        .collect::<VResult<Vec<_>>>()?;
    let fraction_per_million = match m
        .runtime_fraction
        .as_ref()
        .and_then(|f| f.default_value.as_ref())
    {
        Some(f) => Some(per_million(f).map_err(|e| e.at("runtime_fraction"))?),
        None => None,
    };
    let matcher = RouteMatch {
        path,
        case_sensitive: m.case_sensitive.unwrap_or(true),
        headers,
        fraction_per_million,
    };
    let filter_overrides = super::filter::overrides(&r.typed_per_filter_config, &ctx.experiments)?;
    let non_forwarding_action = matches!(r.action, Some(Action::NonForwardingAction(_)));

    let action = match &r.action {
        Some(Action::Route(a)) => {
            match validate_action(a, vhost_retry, plugins, ignored_plugins, ctx)
                .map_err(|e| e.at("route"))?
            {
                Some(mut a) => {
                    a.filter_overrides = filter_overrides.clone();
                    a.auto_host_rewrite = ctx.trusted_xds_server && auto_host_rewrite(r);
                    RouteAction::Forward(a)
                }
                None => return Ok(None),
            }
        }
        Some(_) => RouteAction::NonForwarding,
        None => bail!("no action"),
    };
    Ok(Some(Route {
        matcher,
        action,
        non_forwarding_action,
        filter_overrides,
    }))
}

fn validate_action(
    a: &route_pb::RouteAction,
    vhost_retry: Option<&RetryPolicy>,
    plugins: &BTreeMap<String, ClusterSpecifierPlugin>,
    ignored_plugins: &BTreeSet<String>,
    ctx: &DecodeContext,
) -> VResult<Option<ForwardAction>> {
    use route_pb::route_action::ClusterSpecifier;
    let mut cluster_overrides = BTreeMap::new();
    let clusters = match &a.cluster_specifier {
        Some(ClusterSpecifier::Cluster(c)) => {
            if c.is_empty() {
                bail!("empty cluster name");
            }
            ClusterTarget::Cluster(c.clone())
        }
        Some(ClusterSpecifier::WeightedClusters(w)) => {
            let mut total: u64 = 0;
            let mut out = Vec::new();
            for (i, c) in w.clusters.iter().enumerate() {
                if c.name.is_empty() {
                    bail!("weighted_clusters[{i}]: empty cluster name");
                }
                let o = super::filter::overrides(&c.typed_per_filter_config, &ctx.experiments)
                    .map_err(|e| e.at(format!("weighted_clusters[{i}]")))?;
                if !o.is_empty() {
                    cluster_overrides.insert(c.name.clone(), o);
                }
                let weight = c.weight.unwrap_or(0);
                total += u64::from(weight);
                if weight > 0 {
                    out.push(WeightedCluster {
                        name: c.name.clone(),
                        weight,
                    });
                }
            }
            if total == 0 {
                bail!("weighted_clusters: total weight is zero");
            }
            if total > u64::from(u32::MAX) {
                bail!("weighted_clusters: total weight {total} exceeds u32::MAX");
            }
            ClusterTarget::Weighted(out)
        }
        Some(ClusterSpecifier::ClusterSpecifierPlugin(name)) => {
            if plugins.contains_key(name) {
                ClusterTarget::Plugin(name.clone())
            } else if ignored_plugins.contains(name) {
                return Ok(None);
            } else {
                bail!("unknown cluster specifier plugin {name:?}");
            }
        }
        Some(ClusterSpecifier::ClusterHeader(_)) => return Ok(None),
        Some(ClusterSpecifier::InlineClusterSpecifierPlugin(_)) => {
            bail!("inline cluster specifier plugins are not supported")
        }
        None => bail!("no cluster_specifier"),
    };

    let (max_stream_duration, grpc_timeout_header_max) = match &a.max_stream_duration {
        Some(m) => (
            m.max_stream_duration
                .as_ref()
                .map(duration)
                .transpose()
                .map_err(|e| e.at("max_stream_duration"))?,
            m.grpc_timeout_header_max
                .as_ref()
                .map(duration)
                .transpose()
                .map_err(|e| e.at("grpc_timeout_header_max"))?,
        ),
        None => (None, None),
    };

    let retry_policy = match &a.retry_policy {
        Some(p) => Some(validate_retry(p).map_err(|e| e.at("retry_policy"))?),
        None => vhost_retry.cloned(),
    };

    let mut hash_policies = Vec::new();
    for (i, h) in a.hash_policy.iter().enumerate() {
        use route_pb::route_action::hash_policy::PolicySpecifier;
        let kind = match &h.policy_specifier {
            Some(PolicySpecifier::Header(hd)) => {
                let rewrite = match &hd.regex_rewrite {
                    Some(rw) => {
                        let pattern = rw
                            .pattern
                            .as_ref()
                            .ok_or_else(|| {
                                ValidationError::new(format!(
                                    "hash_policy[{i}]: regex_rewrite has no pattern"
                                ))
                            })?
                            .regex
                            .clone();
                        let re = regex::Regex::new(&pattern).map_err(|e| {
                            ValidationError::new(format!(
                                "hash_policy[{i}]: invalid regex {pattern:?}: {e}"
                            ))
                        })?;
                        Some(RegexRewrite {
                            pattern,
                            re,
                            substitution: rw.substitution.clone(),
                        })
                    }
                    None => None,
                };
                HashPolicyKind::Header {
                    name: hd.header_name.to_ascii_lowercase(),
                    rewrite,
                }
            }
            Some(PolicySpecifier::FilterState(fs)) if fs.key == CHANNEL_ID_KEY => {
                HashPolicyKind::ChannelId
            }
            // Other policies are ignored.
            _ => continue,
        };
        hash_policies.push(HashPolicy {
            kind,
            terminal: h.terminal,
        });
    }

    Ok(Some(ForwardAction {
        clusters,
        max_stream_duration,
        grpc_timeout_header_max,
        retry_policy,
        hash_policies,
        filter_overrides: FilterOverrides::new(),
        cluster_filter_overrides: cluster_overrides,
        auto_host_rewrite: false,
    }))
}

/// Whether a route's action asks for `auto_host_rewrite`.
fn auto_host_rewrite(r: &route_pb::Route) -> bool {
    use route_pb::route::Action;
    use route_pb::route_action::HostRewriteSpecifier;
    matches!(
        &r.action,
        Some(Action::Route(route_pb::RouteAction {
            host_rewrite_specifier: Some(HostRewriteSpecifier::AutoHostRewrite(b)),
            ..
        })) if *b
    )
}

fn validate_retry(p: &route_pb::RetryPolicy) -> VResult<RetryPolicy> {
    let mut retry_on = Vec::new();
    for cond in p.retry_on.split(',').map(str::trim) {
        let code = match cond {
            "cancelled" => Code::Cancelled,
            "deadline-exceeded" => Code::DeadlineExceeded,
            "internal" => Code::Internal,
            "resource-exhausted" => Code::ResourceExhausted,
            "unavailable" => Code::Unavailable,
            // Conditions gRPC does not support are ignored.
            _ => continue,
        };
        if !retry_on.contains(&code) {
            retry_on.push(code);
        }
    }
    let num_retries = p.num_retries.unwrap_or(1);
    let (initial_backoff, max_backoff) = match &p.retry_back_off {
        Some(b) => {
            let base = b
                .base_interval
                .as_ref()
                .ok_or_else(|| ValidationError::new("retry_back_off has no base_interval"))?;
            let base = duration(base).map_err(|e| e.at("base_interval"))?;
            if base.is_zero() {
                bail!("retry_back_off.base_interval is zero");
            }
            let max = match &b.max_interval {
                Some(m) => {
                    let m = duration(m).map_err(|e| e.at("max_interval"))?;
                    if m < base {
                        bail!("retry_back_off.max_interval is below base_interval");
                    }
                    m
                }
                None => base * 10,
            };
            (base, max)
        }
        None => (Duration::from_millis(25), Duration::from_millis(250)),
    };
    Ok(RetryPolicy {
        retry_on,
        max_attempts: num_retries.saturating_add(1),
        initial_backoff,
        max_backoff,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::envoy::config::core::v3 as core_pb;
    use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
    use crate::pb::envoy::r#type::v3 as type_pb;
    use crate::resource::testutil::{any, dur};
    use route_pb::route::Action;
    use route_pb::route_action::ClusterSpecifier;
    use route_pb::route_match::PathSpecifier;

    fn route_to(cluster: &str) -> route_pb::Route {
        route_pb::Route {
            r#match: Some(route_pb::RouteMatch {
                path_specifier: Some(PathSpecifier::Prefix("/".into())),
                ..Default::default()
            }),
            action: Some(Action::Route(route_pb::RouteAction {
                cluster_specifier: Some(ClusterSpecifier::Cluster(cluster.into())),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn rc_with(routes: Vec<route_pb::Route>) -> route_pb::RouteConfiguration {
        route_pb::RouteConfiguration {
            name: "rc".into(),
            virtual_hosts: vec![route_pb::VirtualHost {
                name: "vh".into(),
                domains: vec!["*".into()],
                routes,
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn check(rc: route_pb::RouteConfiguration) -> VResult<RouteConfiguration> {
        let bytes = prost::Message::encode_to_vec(&rc);
        let (name, r) = decode(&bytes, &DecodeContext::default()).unwrap();
        assert_eq!(name, rc.name);
        r
    }

    fn check_err(rc: route_pb::RouteConfiguration, want: &str) {
        let err = check(rc).unwrap_err();
        assert!(err.message().contains(want), "got {err}, want {want:?}");
    }

    fn only_route(rc: &RouteConfiguration) -> &Route {
        assert_eq!(rc.virtual_hosts[0].routes.len(), 1);
        &rc.virtual_hosts[0].routes[0]
    }

    fn forward(r: &Route) -> &ForwardAction {
        match &r.action {
            RouteAction::Forward(f) => f,
            other => panic!("{other:?}"),
        }
    }

    /// A route to `c` whose action sets `auto_host_rewrite` to `rewrite`, or
    /// leaves it unset.
    fn rewriting_route(rewrite: Option<bool>) -> route_pb::RouteConfiguration {
        use route_pb::route_action::HostRewriteSpecifier;
        let mut r = route_to("c");
        if let (Some(Action::Route(a)), Some(rewrite)) = (&mut r.action, rewrite) {
            a.host_rewrite_specifier = Some(HostRewriteSpecifier::AutoHostRewrite(rewrite));
        }
        rc_with(vec![r])
    }

    /// Whether the only route of `rc` rewrites authorities, decoded from a
    /// server that is `trusted` or not.
    fn rewrites(rc: route_pb::RouteConfiguration, trusted: bool) -> bool {
        let ctx = DecodeContext {
            trusted_xds_server: trusted,
            ..DecodeContext::default()
        };
        let bytes = prost::Message::encode_to_vec(&rc);
        let (_, r) = decode(&bytes, &ctx).unwrap();
        forward(only_route(&r.unwrap())).auto_host_rewrite
    }

    #[test]
    fn auto_host_rewrite_is_kept_only_from_a_trusted_server() {
        // gRFC A81: the field is read only when the server is trusted.
        assert!(rewrites(rewriting_route(Some(true)), true));
        assert!(!rewrites(rewriting_route(Some(true)), false));
        assert!(!rewrites(rewriting_route(Some(false)), true));
        assert!(!rewrites(rewriting_route(None), true));
        // Other host rewrites are ignored, as gRPC does.
        let mut rc = rewriting_route(None);
        if let Some(Action::Route(a)) = &mut rc.virtual_hosts[0].routes[0].action {
            a.host_rewrite_specifier =
                Some(route_pb::route_action::HostRewriteSpecifier::HostRewriteLiteral("x".into()));
        }
        assert!(!rewrites(rc, true));
    }

    #[test]
    fn simple_route() {
        let rc = check(rc_with(vec![route_to("c1")])).unwrap();
        let r = only_route(&rc);
        assert_eq!(r.matcher.path, PathMatch::Prefix("/".into()));
        assert!(r.matcher.case_sensitive);
        assert_eq!(forward(r).clusters, ClusterTarget::Cluster("c1".into()));
        assert_eq!(forward(r).retry_policy, None);
    }

    #[test]
    fn path_matching() {
        let mk = |p: PathMatch, case_sensitive| RouteMatch {
            path: p,
            case_sensitive,
            headers: vec![],
            fraction_per_million: None,
        };
        let m = mk(PathMatch::Prefix("/svc/".into()), true);
        assert!(m.matches_path("/svc/M") && !m.matches_path("/SVC/M"));
        let m = mk(PathMatch::Prefix("/svc/".into()), false);
        assert!(m.matches_path("/SVC/M"));
        let m = mk(PathMatch::Path("/svc/M".into()), true);
        assert!(m.matches_path("/svc/M") && !m.matches_path("/svc/m"));
        let m = mk(PathMatch::Path("/svc/M".into()), false);
        assert!(m.matches_path("/svc/m"));
        let m = mk(PathMatch::Regex(Regex::new("/svc/.*").unwrap()), true);
        assert!(m.matches_path("/svc/x") && !m.matches_path("/other/svc/x"));
    }

    #[test]
    fn full_route() {
        let mut r = route_to("unused");
        let m = r.r#match.as_mut().unwrap();
        m.path_specifier = Some(PathSpecifier::SafeRegex(matcher_pb::RegexMatcher {
            regex: "/a/.*".into(),
            engine_type: None,
        }));
        m.case_sensitive = Some(false);
        m.headers = vec![route_pb::HeaderMatcher {
            name: "k".into(),
            header_match_specifier: Some(
                route_pb::header_matcher::HeaderMatchSpecifier::ExactMatch("v".into()),
            ),
            ..Default::default()
        }];
        m.runtime_fraction = Some(core_pb::RuntimeFractionalPercent {
            default_value: Some(type_pb::FractionalPercent {
                numerator: 30,
                denominator: 0,
            }),
            runtime_key: String::new(),
        });
        r.action = Some(Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(ClusterSpecifier::WeightedClusters(
                route_pb::WeightedCluster {
                    clusters: vec![
                        route_pb::weighted_cluster::ClusterWeight {
                            name: "a".into(),
                            weight: Some(3),
                            ..Default::default()
                        },
                        route_pb::weighted_cluster::ClusterWeight {
                            name: "zero".into(),
                            weight: Some(0),
                            ..Default::default()
                        },
                        route_pb::weighted_cluster::ClusterWeight {
                            name: "b".into(),
                            weight: Some(7),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
            )),
            max_stream_duration: Some(route_pb::route_action::MaxStreamDuration {
                max_stream_duration: Some(dur(10, 0)),
                grpc_timeout_header_max: Some(dur(3, 0)),
                grpc_timeout_header_offset: None,
            }),
            retry_policy: Some(route_pb::RetryPolicy {
                retry_on: "cancelled, unavailable,5xx,unavailable".into(),
                num_retries: Some(3),
                retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
                    base_interval: Some(dur(0, 100_000_000)),
                    max_interval: None,
                }),
                ..Default::default()
            }),
            hash_policy: vec![
                route_pb::route_action::HashPolicy {
                    terminal: true,
                    policy_specifier: Some(
                        route_pb::route_action::hash_policy::PolicySpecifier::Header(
                            route_pb::route_action::hash_policy::Header {
                                header_name: "X-User".into(),
                                regex_rewrite: Some(matcher_pb::RegexMatchAndSubstitute {
                                    pattern: Some(matcher_pb::RegexMatcher {
                                        regex: "([a-z]+)-([0-9]+)".into(),
                                        engine_type: None,
                                    }),
                                    substitution: "\\2:\\1".into(),
                                }),
                            },
                        ),
                    ),
                },
                route_pb::route_action::HashPolicy {
                    terminal: false,
                    policy_specifier: Some(
                        route_pb::route_action::hash_policy::PolicySpecifier::FilterState(
                            route_pb::route_action::hash_policy::FilterState {
                                key: CHANNEL_ID_KEY.into(),
                            },
                        ),
                    ),
                },
                route_pb::route_action::HashPolicy {
                    terminal: false,
                    policy_specifier: Some(
                        route_pb::route_action::hash_policy::PolicySpecifier::Cookie(
                            Default::default(),
                        ),
                    ),
                },
            ],
            ..Default::default()
        }));
        let rc = check(rc_with(vec![r])).unwrap();
        let r = only_route(&rc);
        assert!(!r.matcher.case_sensitive);
        assert!(matches!(r.matcher.path, PathMatch::Regex(_)));
        assert_eq!(r.matcher.headers.len(), 1);
        assert_eq!(r.matcher.fraction_per_million, Some(300_000));
        let f = forward(r);
        assert_eq!(
            f.clusters,
            ClusterTarget::Weighted(vec![
                WeightedCluster {
                    name: "a".into(),
                    weight: 3
                },
                WeightedCluster {
                    name: "b".into(),
                    weight: 7
                },
            ])
        );
        assert_eq!(f.max_stream_duration, Some(Duration::from_secs(10)));
        assert_eq!(f.grpc_timeout_header_max, Some(Duration::from_secs(3)));
        assert_eq!(
            f.retry_policy,
            Some(RetryPolicy {
                retry_on: vec![Code::Cancelled, Code::Unavailable],
                max_attempts: 4,
                initial_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_secs(1),
            })
        );
        assert_eq!(f.hash_policies.len(), 2);
        assert!(f.hash_policies[0].terminal);
        match &f.hash_policies[0].kind {
            HashPolicyKind::Header { name, rewrite } => {
                assert_eq!(name, "x-user");
                assert_eq!(rewrite.as_ref().unwrap().apply("ab-12 cd-3"), "12:ab 3:cd");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(f.hash_policies[1].kind, HashPolicyKind::ChannelId);
    }

    #[test]
    fn vhost_retry_policy_is_inherited() {
        let mut rc = rc_with(vec![route_to("c")]);
        rc.virtual_hosts[0].retry_policy = Some(route_pb::RetryPolicy {
            retry_on: "internal".into(),
            ..Default::default()
        });
        let rc = check(rc).unwrap();
        let want = RetryPolicy {
            retry_on: vec![Code::Internal],
            max_attempts: 2,
            initial_backoff: Duration::from_millis(25),
            max_backoff: Duration::from_millis(250),
        };
        assert_eq!(rc.virtual_hosts[0].retry_policy, Some(want.clone()));
        assert_eq!(forward(only_route(&rc)).retry_policy, Some(want));
    }

    #[test]
    fn skipped_routes() {
        let mut q = route_to("q");
        q.r#match.as_mut().unwrap().query_parameters = vec![route_pb::QueryParameterMatcher {
            name: "x".into(),
            ..Default::default()
        }];
        let mut connect = route_to("connect");
        connect.r#match.as_mut().unwrap().path_specifier =
            Some(PathSpecifier::ConnectMatcher(Default::default()));
        let mut header = route_to("h");
        header.action = Some(Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(ClusterSpecifier::ClusterHeader("x".into())),
            ..Default::default()
        }));
        let rc = check(rc_with(vec![q, connect, header, route_to("kept")])).unwrap();
        assert_eq!(
            forward(only_route(&rc)).clusters,
            ClusterTarget::Cluster("kept".into())
        );
    }

    #[test]
    fn non_forwarding_actions() {
        let mut r = route_to("x");
        r.action = Some(Action::NonForwardingAction(Default::default()));
        let mut d = route_to("x");
        d.action = Some(Action::DirectResponse(Default::default()));
        let rc = check(rc_with(vec![r, d])).unwrap();
        assert!(
            rc.virtual_hosts[0]
                .routes
                .iter()
                .all(|r| r.action == RouteAction::NonForwarding)
        );
    }

    fn plugin(name: &str, type_name: &str, optional: bool) -> route_pb::ClusterSpecifierPlugin {
        route_pb::ClusterSpecifierPlugin {
            extension: Some(core_pb::TypedExtensionConfig {
                name: name.into(),
                typed_config: Some(any(type_name, &core_pb::Locality::default())),
            }),
            is_optional: optional,
        }
    }

    fn route_to_plugin(name: &str) -> route_pb::Route {
        let mut r = route_to("x");
        r.action = Some(Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(ClusterSpecifier::ClusterSpecifierPlugin(name.into())),
            ..Default::default()
        }));
        r
    }

    #[test]
    fn cluster_specifier_plugins() {
        let mut rc = rc_with(vec![route_to_plugin("opt"), route_to_plugin("rls")]);
        rc.cluster_specifier_plugins = vec![
            plugin("rls", RLS_PLUGIN_TYPE, false),
            plugin("opt", "some.Unknown", true),
        ];
        let got = check(rc).unwrap();
        assert_eq!(
            forward(only_route(&got)).clusters,
            ClusterTarget::Plugin("rls".into())
        );
        assert_eq!(
            got.cluster_specifier_plugins["rls"].type_name,
            RLS_PLUGIN_TYPE
        );

        let mut rc = rc_with(vec![]);
        rc.cluster_specifier_plugins = vec![plugin("x", "some.Unknown", false)];
        check_err(rc, "unsupported plugin type");

        let mut rc = rc_with(vec![]);
        rc.cluster_specifier_plugins = vec![
            plugin("x", RLS_PLUGIN_TYPE, false),
            plugin("x", RLS_PLUGIN_TYPE, false),
        ];
        check_err(rc, "duplicate plugin name");

        check_err(
            rc_with(vec![route_to_plugin("missing")]),
            "unknown cluster specifier plugin",
        );
    }

    #[test]
    fn filter_overrides() {
        let mut r = route_to("c");
        r.typed_per_filter_config.insert(
            "f".into(),
            any(
                FILTER_CONFIG_TYPE,
                &route_pb::FilterConfig {
                    config: None,
                    is_optional: true,
                    disabled: false,
                },
            ),
        );
        check(rc_with(vec![r])).unwrap();

        let mut r = route_to("c");
        r.typed_per_filter_config.insert(
            "f".into(),
            any("some.Override", &core_pb::Locality::default()),
        );
        check_err(rc_with(vec![r]), "unsupported override");
    }

    #[test]
    fn invalid_route_configs() {
        let mut rc = rc_with(vec![]);
        rc.virtual_hosts[0].domains = vec!["a*b".into()];
        check_err(rc, "invalid domain pattern");

        let mut rc = rc_with(vec![]);
        rc.virtual_hosts[0].domains = vec!["*a*".into()];
        check_err(rc, "invalid domain pattern");

        let mut r = route_to("c");
        r.r#match = None;
        check_err(rc_with(vec![r]), "no match");

        let mut r = route_to("c");
        r.r#match.as_mut().unwrap().path_specifier = None;
        check_err(rc_with(vec![r]), "no path_specifier");

        let mut r = route_to("c");
        r.r#match.as_mut().unwrap().path_specifier =
            Some(PathSpecifier::SafeRegex(matcher_pb::RegexMatcher {
                regex: "(".into(),
                engine_type: None,
            }));
        check_err(rc_with(vec![r]), "invalid regex");

        let mut r = route_to("c");
        r.action = None;
        check_err(rc_with(vec![r]), "no action");

        check_err(rc_with(vec![route_to("")]), "empty cluster name");

        let mut r = route_to("c");
        r.action = Some(Action::Route(route_pb::RouteAction::default()));
        check_err(rc_with(vec![r]), "no cluster_specifier");

        let weighted = |ws: Vec<(&str, u32)>| {
            let mut r = route_to("c");
            r.action = Some(Action::Route(route_pb::RouteAction {
                cluster_specifier: Some(ClusterSpecifier::WeightedClusters(
                    route_pb::WeightedCluster {
                        clusters: ws
                            .into_iter()
                            .map(|(n, w)| route_pb::weighted_cluster::ClusterWeight {
                                name: n.into(),
                                weight: Some(w),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }));
            rc_with(vec![r])
        };
        check_err(weighted(vec![]), "total weight is zero");
        check_err(weighted(vec![("a", 0)]), "total weight is zero");
        check_err(
            weighted(vec![("a", u32::MAX), ("b", 1)]),
            "exceeds u32::MAX",
        );
        check_err(weighted(vec![("", 1)]), "empty cluster name");

        let retry = |p: route_pb::RetryPolicy| {
            let mut r = route_to("c");
            if let Some(Action::Route(a)) = &mut r.action {
                a.retry_policy = Some(p);
            }
            rc_with(vec![r])
        };
        check_err(
            retry(route_pb::RetryPolicy {
                retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
                    base_interval: None,
                    max_interval: None,
                }),
                ..Default::default()
            }),
            "no base_interval",
        );
        check_err(
            retry(route_pb::RetryPolicy {
                retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
                    base_interval: Some(dur(0, 0)),
                    max_interval: None,
                }),
                ..Default::default()
            }),
            "base_interval is zero",
        );
        check_err(
            retry(route_pb::RetryPolicy {
                retry_back_off: Some(route_pb::retry_policy::RetryBackOff {
                    base_interval: Some(dur(2, 0)),
                    max_interval: Some(dur(1, 0)),
                }),
                ..Default::default()
            }),
            "max_interval is below",
        );

        let mut r = route_to("c");
        if let Some(Action::Route(a)) = &mut r.action {
            a.max_stream_duration = Some(route_pb::route_action::MaxStreamDuration {
                max_stream_duration: Some(dur(-5, 0)),
                ..Default::default()
            });
        }
        check_err(rc_with(vec![r]), "max_stream_duration");

        let mut r = route_to("c");
        r.r#match.as_mut().unwrap().runtime_fraction = Some(core_pb::RuntimeFractionalPercent {
            default_value: Some(type_pb::FractionalPercent {
                numerator: 1,
                denominator: 7,
            }),
            runtime_key: String::new(),
        });
        check_err(rc_with(vec![r]), "runtime_fraction");
    }

    #[test]
    fn virtual_host_selection() {
        let vh = |name: &str, domains: &[&str]| VirtualHost {
            name: name.into(),
            domains: domains.iter().map(|d| d.to_string()).collect(),
            routes: vec![],
            retry_policy: None,
            filter_overrides: Default::default(),
        };
        let rc = RouteConfiguration {
            name: "rc".into(),
            virtual_hosts: vec![
                vh("universal", &["*"]),
                vh("prefix", &["foo.*"]),
                vh("long-prefix", &["foo.bar.*"]),
                vh("suffix", &["*.com"]),
                vh("long-suffix", &["*.example.com"]),
                vh("exact", &["exact.example.com", "Other.Example.Com"]),
            ],
            cluster_specifier_plugins: BTreeMap::new(),
        };
        let pick = |host: &str| rc.find_virtual_host(host).map(|v| v.name.as_str());
        assert_eq!(pick("exact.example.com"), Some("exact"));
        assert_eq!(pick("other.example.com"), Some("exact"));
        assert_eq!(pick("EXACT.example.com"), Some("exact"));
        assert_eq!(pick("a.example.com"), Some("long-suffix"));
        assert_eq!(pick("a.com"), Some("suffix"));
        assert_eq!(pick("foo.bar.baz"), Some("long-prefix"));
        assert_eq!(pick("foo.baz"), Some("prefix"));
        assert_eq!(pick("elsewhere"), Some("universal"));
        // A wildcard must match at least one character.
        assert_eq!(pick(".com"), Some("universal"));

        let none = RouteConfiguration {
            name: "rc".into(),
            virtual_hosts: vec![vh("x", &["x.com"])],
            cluster_specifier_plugins: BTreeMap::new(),
        };
        assert!(none.find_virtual_host("y.com").is_none());
    }
}
