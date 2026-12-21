//! The policy model and its decisions: rules of principals and
//! permissions, as gRPC's RBAC (gRFC A41) has them. The JSON policy of gRFC
//! A43 is parsed into it, and xDS can build it from its RBAC filter. Pure
//! logic: no I/O, no runtime.

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use http::HeaderMap;

use super::audit::{AuditCondition, AuditLogger, Loggers};

/// How a string is matched: a principal, a path, a header value.
#[derive(Clone)]
pub struct StringMatch {
    kind: StringKind,
    ignore_case: bool,
}

#[derive(Clone)]
enum StringKind {
    Exact(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
    Present,
    Custom(Arc<dyn Fn(&str) -> bool + Send + Sync>),
}

impl fmt::Debug for StringMatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let case = if self.ignore_case { " (any case)" } else { "" };
        match &self.kind {
            StringKind::Exact(s) => write!(f, "exact {s:?}{case}"),
            StringKind::Prefix(s) => write!(f, "prefix {s:?}{case}"),
            StringKind::Suffix(s) => write!(f, "suffix {s:?}{case}"),
            StringKind::Contains(s) => write!(f, "contains {s:?}{case}"),
            StringKind::Present => f.write_str("present"),
            StringKind::Custom(_) => f.write_str("custom"),
        }
    }
}

impl StringMatch {
    fn of(kind: StringKind) -> Self {
        StringMatch {
            kind,
            ignore_case: false,
        }
    }

    /// Exactly `value`.
    pub fn exact(value: impl Into<String>) -> Self {
        Self::of(StringKind::Exact(value.into()))
    }

    /// Starting with `prefix`.
    pub fn prefix(prefix: impl Into<String>) -> Self {
        Self::of(StringKind::Prefix(prefix.into()))
    }

    /// Ending with `suffix`.
    pub fn suffix(suffix: impl Into<String>) -> Self {
        Self::of(StringKind::Suffix(suffix.into()))
    }

    /// Containing `part`.
    pub fn contains(part: impl Into<String>) -> Self {
        Self::of(StringKind::Contains(part.into()))
    }

    /// Any non-empty value.
    pub fn present() -> Self {
        Self::of(StringKind::Present)
    }

    /// Whatever `matches` says: for matchers grpc-compio doesn't have, such
    /// as xDS's `safe_regex`.
    pub fn custom(matches: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        Self::of(StringKind::Custom(Arc::new(matches)))
    }

    /// Compares ASCII letters without regard to case. No effect on
    /// `present` and `custom`.
    pub fn ignore_case(mut self, ignore: bool) -> Self {
        self.ignore_case = ignore;
        self
    }

    /// A gRFC A43 pattern: `*` (present), `abc*` (prefix), `*abc`
    /// (suffix), or `abc` (exact). A trailing star wins over a leading one,
    /// and a star elsewhere is a plain character.
    pub fn from_pattern(pattern: &str) -> Self {
        if pattern == "*" {
            Self::present()
        } else if let Some(prefix) = pattern.strip_suffix('*') {
            Self::prefix(prefix)
        } else if let Some(suffix) = pattern.strip_prefix('*') {
            Self::suffix(suffix)
        } else {
            Self::exact(pattern)
        }
    }

    /// The value of an exact matcher, and whether it ignores case.
    #[cfg(all(feature = "tls", feature = "client"))]
    pub(crate) fn exact_value(&self) -> Option<(&str, bool)> {
        match &self.kind {
            StringKind::Exact(value) => Some((value, self.ignore_case)),
            _ => None,
        }
    }

    /// Whether `value` matches.
    pub fn matches(&self, value: &str) -> bool {
        let fold = |s: &str| -> String {
            if self.ignore_case {
                s.to_ascii_lowercase()
            } else {
                s.to_owned() // coverage: unreachable (case folding runs only when case is ignored)
            }
        };
        match &self.kind {
            StringKind::Present => !value.is_empty(),
            StringKind::Custom(matches) => matches(value),
            StringKind::Exact(s) if !self.ignore_case => value == s,
            StringKind::Prefix(s) if !self.ignore_case => value.starts_with(s.as_str()),
            StringKind::Suffix(s) if !self.ignore_case => value.ends_with(s.as_str()),
            StringKind::Contains(s) if !self.ignore_case => value.contains(s.as_str()),
            StringKind::Exact(s) => fold(value) == fold(s),
            StringKind::Prefix(s) => fold(value).starts_with(&fold(s)),
            StringKind::Suffix(s) => fold(value).ends_with(&fold(s)),
            StringKind::Contains(s) => fold(value).contains(&fold(s)),
        }
    }
}

/// How a header is matched.
#[derive(Clone, Debug)]
pub struct HeaderMatch {
    name: String,
    test: HeaderTest,
    invert: bool,
}

#[derive(Clone, Debug)]
enum HeaderTest {
    Value(StringMatch),
    Present(bool),
    /// An integer in `[start, end)`.
    Range(i64, i64),
}

impl HeaderMatch {
    fn of(name: &str, test: HeaderTest) -> Self {
        HeaderMatch {
            name: name.to_ascii_lowercase(),
            test,
            invert: false,
        }
    }

    /// Header `name` (any case) has a value `value` matches. Several values
    /// of one header are joined with `,` first; binary (`-bin`) headers
    /// are matched in their base64 form, as sent. The pseudo-headers
    /// `:path`, `:authority` and `:method` match the request's.
    pub fn value(name: &str, value: StringMatch) -> Self {
        Self::of(name, HeaderTest::Value(value))
    }

    /// Header `name` is present (`true`) or absent (`false`).
    pub fn present(name: &str, present: bool) -> Self {
        Self::of(name, HeaderTest::Present(present))
    }

    /// Header `name` is an integer in `[start, end)`.
    pub fn range(name: &str, start: i64, end: i64) -> Self {
        Self::of(name, HeaderTest::Range(start, end))
    }

    /// Matches where it otherwise wouldn't, and the other way round; but a
    /// missing header never matches a value or range test, inverted or not
    /// (gRFC A41).
    pub fn invert(mut self, invert: bool) -> Self {
        self.invert = invert;
        self
    }

    fn matches(&self, facts: &Facts<'_>) -> bool {
        let value = facts.header(&self.name);
        let matched = match (&self.test, &value) {
            (HeaderTest::Present(present), _) => value.is_some() == *present,
            // A missing header matches no value test, inverted or not.
            (_, None) => return false,
            (HeaderTest::Value(test), Some(value)) => test.matches(value),
            (HeaderTest::Range(start, end), Some(value)) => {
                value.parse::<i64>().is_ok_and(|n| *start <= n && n < *end)
            }
        };
        matched != self.invert
    }
}

/// An IP address range: an address and the length of its prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cidr {
    addr: IpAddr,
    prefix_len: u8,
}

/// Why [`Cidr::new`] refused a range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum CidrError {
    /// The prefix length is longer than the address.
    #[error("prefix length {0} is longer than the address")]
    PrefixTooLong(u8),
}

impl Cidr {
    /// The addresses whose first `prefix_len` bits are those of `addr`.
    ///
    /// # Errors
    ///
    /// [`CidrError`] if `prefix_len` is over 32 for IPv4, or 128 for IPv6.
    pub fn new(addr: IpAddr, prefix_len: u8) -> Result<Self, CidrError> {
        let bits = if addr.is_ipv4() { 32 } else { 128 };
        if prefix_len > bits {
            return Err(CidrError::PrefixTooLong(prefix_len));
        }
        Ok(Cidr { addr, prefix_len })
    }

    /// Whether `ip` is in the range. An IPv4 address is never in an IPv6
    /// range, or the other way round.
    pub fn contains(&self, ip: IpAddr) -> bool {
        let (ours, theirs, bits) = match (self.addr, ip) {
            (IpAddr::V4(a), IpAddr::V4(b)) => (u32::from(a) as u128, u32::from(b) as u128, 32),
            (IpAddr::V6(a), IpAddr::V6(b)) => (u128::from(a), u128::from(b), 128),
            _ => return false,
        };
        if self.prefix_len == 0 {
            return true;
        }
        let shift = bits - u32::from(self.prefix_len);
        ours >> shift == theirs >> shift
    }
}

/// Who may make a call.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Principal {
    /// Anyone.
    Any,
    /// A TLS peer. With a name, one whose certificate has a URI SAN, DNS
    /// SAN or subject (RFC 2253) it matches; a peer that sent no
    /// certificate matches only when `""` does. Never a plaintext peer.
    Authenticated(Option<StringMatch>),
    /// A peer whose address is in the range. With no proxies in front,
    /// the source, direct remote and remote addresses are the same: the
    /// connection's peer.
    SourceIp(Cidr),
    /// As [`SourceIp`](Self::SourceIp).
    DirectRemoteIp(Cidr),
    /// As [`SourceIp`](Self::SourceIp).
    RemoteIp(Cidr),
    /// A request with a header.
    Header(HeaderMatch),
    /// A request to a path (`/package.Service/Method`).
    Path(StringMatch),
    /// All of these.
    And(Vec<Principal>),
    /// Any of these.
    Or(Vec<Principal>),
    /// Not this.
    Not(Box<Principal>),
}

/// What a call may do.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Permission {
    /// Anything.
    Any,
    /// A request with a header.
    Header(HeaderMatch),
    /// A request to a path (`/package.Service/Method`).
    Path(StringMatch),
    /// A connection to a server address in the range.
    DestinationIp(Cidr),
    /// A connection to this server port.
    DestinationPort(u16),
    /// A connection to a server port in `[start, end)`.
    DestinationPortRange(u16, u32),
    /// All of these.
    And(Vec<Permission>),
    /// Any of these.
    Or(Vec<Permission>),
    /// Not this.
    Not(Box<Permission>),
}

impl Principal {
    fn matches(&self, facts: &Facts<'_>) -> bool {
        match self {
            Principal::Any => true,
            Principal::Authenticated(name) => match (facts.peer, name) {
                (Peer::Plaintext, _) => false,
                (Peer::Tls(_), None) => true,
                (Peer::Tls(names), Some(name)) if names.is_empty() => name.matches(""),
                (Peer::Tls(names), Some(name)) => names.iter().any(|n| name.matches(n)),
            },
            Principal::SourceIp(range)
            | Principal::DirectRemoteIp(range)
            | Principal::RemoteIp(range) => facts.remote.is_some_and(|a| range.contains(a.ip())),
            Principal::Header(header) => header.matches(facts),
            Principal::Path(path) => path.matches(facts.path),
            Principal::And(all) => all.iter().all(|p| p.matches(facts)),
            Principal::Or(any) => any.iter().any(|p| p.matches(facts)),
            Principal::Not(not) => !not.matches(facts),
        }
    }

    fn names_peer(&self) -> bool {
        match self {
            Principal::Authenticated(Some(_)) => true,
            Principal::And(list) | Principal::Or(list) => list.iter().any(Principal::names_peer),
            Principal::Not(not) => not.names_peer(),
            _ => false,
        }
    }
}

impl Permission {
    fn matches(&self, facts: &Facts<'_>) -> bool {
        match self {
            Permission::Any => true,
            Permission::Header(header) => header.matches(facts),
            Permission::Path(path) => path.matches(facts.path),
            Permission::DestinationIp(range) => facts.local.is_some_and(|a| range.contains(a.ip())),
            Permission::DestinationPort(port) => facts.local.is_some_and(|a| a.port() == *port),
            Permission::DestinationPortRange(start, end) => facts
                .local
                .is_some_and(|a| *start <= a.port() && u32::from(a.port()) < *end),
            Permission::And(all) => all.iter().all(|p| p.matches(facts)),
            Permission::Or(any) => any.iter().any(|p| p.matches(facts)),
            Permission::Not(not) => !not.matches(facts),
        }
    }
}

/// A named rule: it matches a call when one of its principals and one of
/// its permissions do. A rule with no principals or no permissions matches
/// nothing.
#[derive(Clone, Debug)]
pub struct Rule {
    name: String,
    principals: Vec<Principal>,
    permissions: Vec<Permission>,
}

impl Rule {
    /// A rule with no principals or permissions yet.
    pub fn new(name: impl Into<String>) -> Self {
        Rule {
            name: name.into(),
            principals: Vec::new(),
            permissions: Vec::new(),
        }
    }

    /// Adds a principal: the rule takes any of them.
    pub fn principal(mut self, principal: Principal) -> Self {
        self.principals.push(principal);
        self
    }

    /// Adds a permission: the rule takes any of them.
    pub fn permission(mut self, permission: Permission) -> Self {
        self.permissions.push(permission);
        self
    }

    /// The rule's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    fn matches(&self, facts: &Facts<'_>) -> bool {
        self.principals.iter().any(|p| p.matches(facts))
            && self.permissions.iter().any(|p| p.matches(facts))
    }

    pub(crate) fn names_peer(&self) -> bool {
        self.principals.iter().any(Principal::names_peer)
    }
}

/// Who the peer is, as far as principals go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Peer {
    /// No TLS: no authenticated principal matches.
    Plaintext,
    /// TLS, with the names of the client's certificate: its URI SANs, DNS
    /// SANs and subject. None when the client sent no certificate.
    Tls(Vec<String>),
}

/// What a call is checked on.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Facts<'a> {
    /// `/package.Service/Method`.
    pub(crate) path: &'a str,
    pub(crate) authority: Option<&'a str>,
    pub(crate) method: &'a str,
    pub(crate) headers: &'a HeaderMap,
    pub(crate) peer: &'a Peer,
    pub(crate) local: Option<SocketAddr>,
    pub(crate) remote: Option<SocketAddr>,
}

impl Facts<'_> {
    /// The value of header `name` (lower case), several joined with `,`;
    /// `None` when absent or not text.
    fn header(&self, name: &str) -> Option<String> {
        match name {
            ":path" => return Some(self.path.to_owned()),
            ":method" => return Some(self.method.to_owned()),
            // A transport header, not the application's: as if absent (gRFC A41).
            "te" => return None,
            ":authority" | "host" => {
                if let Some(authority) = self.authority {
                    return Some(authority.to_owned());
                }
            }
            _ => {}
        }
        let name = if name == ":authority" { "host" } else { name };
        let mut values = self.headers.get_all(name).iter();
        let mut joined = values.next()?.to_str().ok()?.to_owned();
        for value in values {
            joined.push(',');
            joined.push_str(value.to_str().ok()?);
        }
        Some(joined)
    }
}

/// The decision for one call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Decision {
    /// An allow rule matched, and no deny rule did.
    Allow { rule: String },
    /// A deny rule matched (`Some`), or no allow rule did (`None`).
    Deny { rule: Option<String> },
}

/// An authorization policy: deny rules, then allow rules.
///
/// A call is denied when a deny rule matches it, allowed when an allow rule
/// does, and denied when none does. Build one in code from [`Rule`]s, or
/// parse gRPC's JSON policy (gRFC A43) with
/// [`from_json`](Self::from_json).
///
/// ```
/// use grpc_compio::authz::{AuthorizationPolicy, Permission, Principal, Rule, StringMatch};
///
/// let policy = AuthorizationPolicy::new("example")
///     .deny_rule(
///         Rule::new("no-secrets")
///             .principal(Principal::Any)
///             .permission(Permission::Path(StringMatch::suffix("/Secret"))),
///     )
///     .allow_rule(
///         Rule::new("admins")
///             .principal(Principal::Authenticated(Some(StringMatch::exact(
///                 "spiffe://example.org/admin",
///             ))))
///             .permission(Permission::Any),
///     );
/// assert_eq!(policy.name(), "example");
/// ```
#[derive(Clone, Debug)]
pub struct AuthorizationPolicy {
    name: String,
    deny: Vec<Rule>,
    allow: Vec<Rule>,
    audit_condition: AuditCondition,
    audit_loggers: Loggers,
}

impl AuthorizationPolicy {
    /// A policy with no rules: it denies every call.
    pub fn new(name: impl Into<String>) -> Self {
        AuthorizationPolicy {
            name: name.into(),
            deny: Vec::new(),
            allow: Vec::new(),
            audit_condition: AuditCondition::None,
            audit_loggers: Loggers::default(),
        }
    }

    /// Adds a deny rule.
    pub fn deny_rule(mut self, rule: Rule) -> Self {
        self.deny.push(rule);
        self
    }

    /// Adds an allow rule.
    pub fn allow_rule(mut self, rule: Rule) -> Self {
        self.allow.push(rule);
        self
    }

    /// When the policy calls its audit loggers (gRFC A59). [`AuditCondition::None`]
    /// (never) unless set.
    pub fn audit_condition(mut self, condition: AuditCondition) -> Self {
        self.audit_condition = condition;
        self
    }

    /// Adds an audit logger. Every logger runs, in the order added, for each
    /// call that meets the [`audit_condition`](Self::audit_condition).
    pub fn audit_logger(mut self, logger: impl AuditLogger) -> Self {
        self.audit_loggers.0.push(Arc::new(logger));
        self
    }

    /// The audit condition, and the loggers to call when it holds.
    pub(crate) fn auditing(&self) -> (AuditCondition, &[Arc<dyn AuditLogger>]) {
        (self.audit_condition, &self.audit_loggers.0)
    }

    /// The policy's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether any rule looks at the client's certificate.
    pub(crate) fn needs_principals(&self) -> bool {
        self.deny.iter().chain(&self.allow).any(Rule::names_peer)
    }

    /// The decision for a call.
    pub(crate) fn decide(&self, facts: &Facts<'_>) -> Decision {
        if let Some(rule) = self.deny.iter().find(|rule| rule.matches(facts)) {
            return Decision::Deny {
                rule: Some(rule.name.clone()),
            };
        }
        match self.allow.iter().find(|rule| rule.matches(facts)) {
            Some(rule) => Decision::Allow {
                rule: rule.name.clone(),
            },
            None => Decision::Deny { rule: None },
        }
    }
}

#[cfg(test)]
mod tests;
