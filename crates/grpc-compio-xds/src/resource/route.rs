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

mod action;
mod validate;

use action::*;
pub(crate) use validate::validate;

#[cfg(test)]
mod tests;
