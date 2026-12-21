//! The policy model and its decisions: rules of principals and
//! permissions, as gRPC's RBAC (gRFC A41) has them. The JSON policy of gRFC
//! A43 is parsed into it, and xDS can build it from its RBAC filter. Pure
//! logic: no I/O, no runtime.

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use http::HeaderMap;

use super::audit::{AuditCondition, AuditLogger, Loggers};

mod matchers;

pub use matchers::*;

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
