//! The authorization policy of gRFC A43: its JSON form, and the decision
//! for one request. Pure logic: no I/O, no runtime.

use std::fmt;

use http::HeaderMap;
use serde_json::{Map, Value};

/// Why a policy was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid authorization policy: {0}")]
pub struct PolicyError(String);

fn invalid<T>(message: impl fmt::Display) -> Result<T, PolicyError> {
    Err(PolicyError(message.to_string()))
}

/// A pattern for a principal, a path or a header value.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Pattern {
    /// `*`: any non-empty value.
    Present,
    /// `abc*`.
    Prefix(String),
    /// `*abc`.
    Suffix(String),
    /// `abc`.
    Exact(String),
}

impl Pattern {
    fn parse(text: &str) -> Pattern {
        if text == "*" {
            Pattern::Present
        } else if let Some(prefix) = text.strip_suffix('*') {
            Pattern::Prefix(prefix.to_owned())
        } else if let Some(suffix) = text.strip_prefix('*') {
            Pattern::Suffix(suffix.to_owned())
        } else {
            Pattern::Exact(text.to_owned())
        }
    }

    fn matches(&self, value: &str) -> bool {
        match self {
            Pattern::Present => !value.is_empty(),
            Pattern::Prefix(prefix) => value.starts_with(prefix.as_str()),
            Pattern::Suffix(suffix) => value.ends_with(suffix.as_str()),
            Pattern::Exact(exact) => value == exact,
        }
    }
}

/// A header a rule asks for: its name, lower case, and the patterns of
/// which one must match.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HeaderRule {
    name: http::HeaderName,
    values: Vec<Pattern>,
}

/// One allow or deny rule. Empty lists ask for nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Rule {
    name: String,
    principals: Vec<Pattern>,
    paths: Vec<Pattern>,
    headers: Vec<HeaderRule>,
}

/// Who the peer is, as far as principals go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Peer {
    /// No TLS: no principal matches.
    Plaintext,
    /// TLS, with the names of the client's certificate: its URI SANs, DNS
    /// SANs and subject. None when the client sent no certificate.
    Tls(Vec<String>),
}

/// What a request is checked on.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Facts<'a> {
    /// `/package.Service/Method`.
    pub(crate) path: &'a str,
    pub(crate) headers: &'a HeaderMap,
    pub(crate) peer: &'a Peer,
}

/// The decision for one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Decision {
    /// An allow rule matched, and no deny rule did.
    Allow { rule: String },
    /// A deny rule matched (`Some`), or no allow rule did (`None`).
    Deny { rule: Option<String> },
}

impl Rule {
    fn matches(&self, facts: &Facts<'_>) -> bool {
        self.principal_matches(facts.peer)
            && any_or_empty(&self.paths, |p| p.matches(facts.path))
            && self.headers.iter().all(|h| h.matches(facts.headers))
    }

    fn principal_matches(&self, peer: &Peer) -> bool {
        if self.principals.is_empty() {
            return true;
        }
        match peer {
            Peer::Plaintext => false,
            // A client without a certificate matches only "".
            Peer::Tls(names) if names.is_empty() => self.principals.iter().any(|p| p.matches("")),
            Peer::Tls(names) => self
                .principals
                .iter()
                .any(|p| names.iter().any(|name| p.matches(name))),
        }
    }
}

impl HeaderRule {
    fn matches(&self, headers: &HeaderMap) -> bool {
        let mut values = headers.get_all(&self.name).iter();
        let Some(first) = values.next() else {
            return false;
        };
        // Several values match as one, joined by commas.
        let mut joined = match first.to_str() {
            Ok(value) => value.to_owned(),
            Err(_) => return false,
        };
        for value in values {
            let Ok(value) = value.to_str() else {
                return false;
            };
            joined.push(',');
            joined.push_str(value);
        }
        self.values.iter().any(|p| p.matches(&joined))
    }
}

fn any_or_empty(patterns: &[Pattern], matches: impl Fn(&Pattern) -> bool) -> bool {
    patterns.is_empty() || patterns.iter().any(matches)
}

/// An authorization policy, as gRFC A43 defines it: deny rules, then
/// allow rules, over the client's principal, the method's path and the
/// request headers.
///
/// A request is denied when a deny rule matches it, allowed when an allow
/// rule does, and denied when none does. A rule matches when each of its
/// parts does: one of its `principals`, one of its `paths`, and every one
/// of its `headers` (each with one of its `values`); a part that is absent
/// or empty matches anything.
///
/// Principals, paths and header values are matched exactly (`abc`), by
/// prefix (`abc*`), by suffix (`*abc`), or by presence (`*`: any non-empty
/// value). A principal matches only over TLS, against the client
/// certificate's URI SANs, DNS SANs and subject (RFC 2253); a client that
/// sent no certificate has the principal `""`. Several values of one header
/// are joined with `,` before matching, and binary (`-bin`) headers are
/// matched in their base64 form, as sent.
///
/// ```
/// use grpc_compio::authz::AuthorizationPolicy;
///
/// let policy = AuthorizationPolicy::from_json(r#"{
///     "name": "example",
///     "deny_rules": [
///         { "name": "no-secrets", "request": { "paths": ["*/Secret"] } }
///     ],
///     "allow_rules": [
///         {
///             "name": "admins",
///             "source": { "principals": ["spiffe://example.org/admin"] }
///         },
///         {
///             "name": "reads",
///             "request": {
///                 "paths": ["/pkg.Store/Get*"],
///                 "headers": [{ "key": "x-team", "values": ["red", "blue"] }]
///             }
///         }
///     ]
/// }"#)?;
/// assert_eq!(policy.name(), "example");
/// # Ok::<(), grpc_compio::authz::PolicyError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizationPolicy {
    name: String,
    deny: Vec<Rule>,
    allow: Vec<Rule>,
}

impl AuthorizationPolicy {
    /// Parses a policy from its JSON form.
    ///
    /// # Errors
    ///
    /// [`PolicyError`] when the JSON doesn't parse; when `name` or
    /// `allow_rules` (or a rule's `name`, or a header's `key` or `values`) is
    /// missing; when a field has the wrong type or isn't one the policy
    /// format has; when a header's `values` is empty; and when a rule asks
    /// for a header gRPC doesn't let policies see: a pseudo-header
    /// (`:path`), a `grpc-` header, `host`, or a hop-by-hop header
    /// (`connection`, `te`, ...).
    pub fn from_json(json: &str) -> Result<Self, PolicyError> {
        let value: Value = match serde_json::from_str(json) {
            Ok(value) => value,
            Err(error) => return invalid(format!("not JSON: {error}")),
        };
        let top = object(&value, "the policy")?;
        only(top, "the policy", &["name", "deny_rules", "allow_rules"])?;
        let name = required_string(top, "name", "the policy")?;
        let deny = match top.get("deny_rules") {
            None => Vec::new(),
            Some(rules) => parse_rules(rules, "deny_rules")?,
        };
        let allow = match top.get("allow_rules") {
            None => return invalid("\"allow_rules\" is missing"),
            Some(rules) => parse_rules(rules, "allow_rules")?,
        };
        Ok(AuthorizationPolicy { name, deny, allow })
    }

    /// The policy's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether any rule names principals, which then need the client's
    /// certificate.
    pub(crate) fn needs_principals(&self) -> bool {
        self.deny
            .iter()
            .chain(&self.allow)
            .any(|rule| !rule.principals.is_empty())
    }

    /// The decision for a request.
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

impl std::str::FromStr for AuthorizationPolicy {
    type Err = PolicyError;

    fn from_str(json: &str) -> Result<Self, PolicyError> {
        Self::from_json(json)
    }
}

fn object<'a>(value: &'a Value, what: &str) -> Result<&'a Map<String, Value>, PolicyError> {
    match value {
        Value::Object(map) => Ok(map),
        _ => invalid(format!("{what} must be an object")),
    }
}

fn array<'a>(value: &'a Value, what: &str) -> Result<&'a Vec<Value>, PolicyError> {
    match value {
        Value::Array(items) => Ok(items),
        _ => invalid(format!("{what} must be an array")),
    }
}

/// Refuses fields other than `known`.
fn only(map: &Map<String, Value>, what: &str, known: &[&str]) -> Result<(), PolicyError> {
    match map.keys().find(|key| !known.contains(&key.as_str())) {
        Some(key) => invalid(format!("{what} has an unknown field \"{key}\"")),
        None => Ok(()),
    }
}

fn required_string(
    map: &Map<String, Value>,
    field: &str,
    what: &str,
) -> Result<String, PolicyError> {
    match map.get(field) {
        None => invalid(format!("\"{field}\" of {what} is missing")),
        Some(Value::String(text)) => Ok(text.clone()),
        Some(_) => invalid(format!("\"{field}\" of {what} must be a string")),
    }
}

/// A list of patterns; empty when absent.
fn patterns(
    map: &Map<String, Value>,
    field: &str,
    what: &str,
) -> Result<Vec<Pattern>, PolicyError> {
    let Some(value) = map.get(field) else {
        return Ok(Vec::new());
    };
    let what = format!("\"{field}\" of {what}");
    array(value, &what)?
        .iter()
        .map(|item| match item {
            Value::String(text) => Ok(Pattern::parse(text)),
            _ => invalid(format!("{what} must hold strings")),
        })
        .collect()
}

fn parse_rules(value: &Value, field: &str) -> Result<Vec<Rule>, PolicyError> {
    array(value, &format!("\"{field}\""))?
        .iter()
        .enumerate()
        .map(|(i, rule)| parse_rule(rule, &format!("{field}[{i}]")))
        .collect()
}

fn parse_rule(value: &Value, what: &str) -> Result<Rule, PolicyError> {
    let map = object(value, what)?;
    only(map, what, &["name", "source", "request"])?;
    let name = required_string(map, "name", what)?;
    let mut rule = Rule {
        name,
        principals: Vec::new(),
        paths: Vec::new(),
        headers: Vec::new(),
    };
    if let Some(source) = map.get("source") {
        let what = format!("the source of {what}");
        let source = object(source, &what)?;
        only(source, &what, &["principals"])?;
        rule.principals = patterns(source, "principals", &what)?;
    }
    if let Some(request) = map.get("request") {
        let what = format!("the request of {what}");
        let request = object(request, &what)?;
        only(request, &what, &["paths", "headers"])?;
        rule.paths = patterns(request, "paths", &what)?;
        if let Some(headers) = request.get("headers") {
            let what = format!("\"headers\" of {what}");
            rule.headers = array(headers, &what)?
                .iter()
                .enumerate()
                .map(|(i, header)| parse_header(header, &format!("{what}[{i}]")))
                .collect::<Result<_, _>>()?;
        }
    }
    Ok(rule)
}

/// Headers a policy may not ask for: gRPC handles them itself, or they
/// describe the hop rather than the request.
fn unsupported_header(name: &str) -> bool {
    const HOP_BY_HOP: &[&str] = &[
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ];
    name.starts_with(':')
        || name.starts_with("grpc-")
        || name == "host"
        || HOP_BY_HOP.contains(&name)
}

fn parse_header(value: &Value, what: &str) -> Result<HeaderRule, PolicyError> {
    let map = object(value, what)?;
    only(map, what, &["key", "values"])?;
    let key = required_string(map, "key", what)?.to_ascii_lowercase();
    if unsupported_header(&key) {
        return invalid(format!("{what} asks for the unsupported header \"{key}\""));
    }
    let Ok(name) = http::HeaderName::from_bytes(key.as_bytes()) else {
        return invalid(format!("{what} has the invalid header name \"{key}\""));
    };
    if !map.contains_key("values") {
        return invalid(format!("\"values\" of {what} is missing"));
    }
    let values = patterns(map, "values", what)?;
    if values.is_empty() {
        return invalid(format!("\"values\" of {what} is empty"));
    }
    Ok(HeaderRule { name, values })
}

#[cfg(test)]
mod tests;
