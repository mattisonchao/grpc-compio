//! gRPC's JSON authorization policy (gRFC A43), parsed into the policy
//! model of [`rbac`](super::rbac).

use std::fmt;

use serde_json::{Map, Value};

use super::rbac::{AuthorizationPolicy, HeaderMatch, Permission, Principal, Rule, StringMatch};

/// Why a policy was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid authorization policy: {0}")]
pub struct PolicyError(pub(crate) String);

fn invalid<T>(message: impl fmt::Display) -> Result<T, PolicyError> {
    Err(PolicyError(message.to_string()))
}

impl AuthorizationPolicy {
    /// Parses gRPC's JSON authorization policy (gRFC A43).
    ///
    /// A JSON rule matches when each of its parts does: one of its
    /// `principals`, one of its `paths`, and every one of its `headers`
    /// (each with one of its `values`); a part that is absent or empty
    /// matches anything. Principals, paths and header values are patterns
    /// (see [`StringMatch::from_pattern`]). A principal matches only over
    /// TLS, against the client certificate's URI SANs, DNS SANs and subject
    /// (RFC 2253); a client that sent no certificate has the principal `""`.
    /// Several values of one header are joined with `,` before matching,
    /// and binary (`-bin`) headers are matched in their base64 form.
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
        let mut policy = AuthorizationPolicy::new(required_string(top, "name", "the policy")?);
        if let Some(rules) = top.get("deny_rules") {
            for rule in parse_rules(rules, "deny_rules")? {
                policy = policy.deny_rule(rule);
            }
        }
        match top.get("allow_rules") {
            None => return invalid("\"allow_rules\" is missing"),
            Some(rules) => {
                for rule in parse_rules(rules, "allow_rules")? {
                    policy = policy.allow_rule(rule);
                }
            }
        }
        Ok(policy)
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
) -> Result<Vec<StringMatch>, PolicyError> {
    let Some(value) = map.get(field) else {
        return Ok(Vec::new());
    };
    let what = format!("\"{field}\" of {what}");
    array(value, &what)?
        .iter()
        .map(|item| match item {
            Value::String(text) => Ok(StringMatch::from_pattern(text)),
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

/// A JSON rule as a policy rule: its principals, each an authenticated
/// name, or anyone; one permission, all of the paths (any one) and the
/// headers (each).
fn parse_rule(value: &Value, what: &str) -> Result<Rule, PolicyError> {
    let map = object(value, what)?;
    only(map, what, &["name", "source", "request"])?;
    let mut rule = Rule::new(required_string(map, "name", what)?);
    let mut principals = Vec::new();
    if let Some(source) = map.get("source") {
        let what = format!("the source of {what}");
        let source = object(source, &what)?;
        only(source, &what, &["principals"])?;
        principals = patterns(source, "principals", &what)?;
    }
    if principals.is_empty() {
        rule = rule.principal(Principal::Any);
    }
    for name in principals {
        rule = rule.principal(Principal::Authenticated(Some(name)));
    }
    let mut parts = Vec::new();
    if let Some(request) = map.get("request") {
        let what = format!("the request of {what}");
        let request = object(request, &what)?;
        only(request, &what, &["paths", "headers"])?;
        let paths = patterns(request, "paths", &what)?;
        if !paths.is_empty() {
            parts.push(Permission::Or(
                paths.into_iter().map(Permission::Path).collect(),
            ));
        }
        if let Some(headers) = request.get("headers") {
            let what = format!("\"headers\" of {what}");
            for (i, header) in array(headers, &what)?.iter().enumerate() {
                parts.push(parse_header(header, &format!("{what}[{i}]"))?);
            }
        }
    }
    Ok(rule.permission(if parts.is_empty() {
        Permission::Any
    } else {
        Permission::And(parts)
    }))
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

/// A JSON header: any of its values.
fn parse_header(value: &Value, what: &str) -> Result<Permission, PolicyError> {
    let map = object(value, what)?;
    only(map, what, &["key", "values"])?;
    let key = required_string(map, "key", what)?.to_ascii_lowercase();
    if unsupported_header(&key) {
        return invalid(format!("{what} asks for the unsupported header \"{key}\""));
    }
    if http::HeaderName::from_bytes(key.as_bytes()).is_err() {
        return invalid(format!("{what} has the invalid header name \"{key}\""));
    }
    if !map.contains_key("values") {
        return invalid(format!("\"values\" of {what} is missing"));
    }
    let values = patterns(map, "values", what)?;
    if values.is_empty() {
        return invalid(format!("\"values\" of {what} is empty"));
    }
    Ok(Permission::Or(
        values
            .into_iter()
            .map(|value| Permission::Header(HeaderMatch::value(&key, value)))
            .collect(),
    ))
}

#[cfg(test)]
mod tests;
