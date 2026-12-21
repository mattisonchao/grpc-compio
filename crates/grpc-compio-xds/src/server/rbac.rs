//! The RBAC HTTP filter on servers ([gRFC A41]): its config and per-route
//! overrides, validated into grpc-compio's authorization policies.
//!
//! An `ALLOW` config allows the calls one of its policies matches; a `DENY`
//! config denies them and allows the rest; a `LOG` config, or no `rules`,
//! allows everything. Shadow rules are ignored. Conditions, and matchers a
//! gRPC server has no data for (metadata, filter state, custom matchers),
//! make the config invalid, except that `metadata` is taken as never
//! matching and `requested_server_name` as the empty name, as A41 says.
//!
//! [gRFC A41]: https://github.com/grpc/proposal/blob/master/A41-xds-rbac.md

use std::net::IpAddr;
use std::sync::Arc;

use grpc_compio::authz::{
    AuditCondition, AuditLogger, AuthorizationPolicy, Cidr, HeaderMatch, Permission, Principal,
    Rule, StringMatch, create_audit_logger,
};
use prost::Message;

use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::rbac::v3 as rbac_pb;
use crate::pb::envoy::extensions::filters::http::rbac::v3 as filter_pb;
use crate::pb::udpa::r#type::v1 as udpa_type;
use crate::pb::xds::r#type::v3 as xds_type;
use crate::resource::experiments::Experiments;
use crate::resource::matcher::{self, HeaderMatcher, StringMatcher};
use crate::resource::{VResult, ValidationError, bail, decode_msg, struct_json, type_name};

/// The type of the filter's config.
pub(crate) const RBAC_TYPE: &str = "envoy.extensions.filters.http.rbac.v3.RBAC";
/// The type of its per-route override.
pub(crate) const RBAC_PER_ROUTE_TYPE: &str = "envoy.extensions.filters.http.rbac.v3.RBACPerRoute";

/// A validated RBAC filter config: the policy calls must pass, or none
/// when everything is allowed.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct RbacConfig {
    /// The policy; `None` allows every call.
    pub policy: Option<Arc<AuthorizationPolicy>>,
    /// The config it came from, to compare by.
    source: Vec<u8>,
}

impl PartialEq for RbacConfig {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source
    }
}

impl Eq for RbacConfig {}

/// Validates the filter's config.
pub(crate) fn validate_filter(
    bytes: &[u8],
    filter_name: &str,
    experiments: &Experiments,
) -> VResult<RbacConfig> {
    let config = filter_pb::Rbac::decode(bytes)
        .map_err(|e| ValidationError::new(format!("cannot decode RBAC: {e}")))?;
    Ok(RbacConfig {
        source: bytes.to_vec(),
        ..validate_config(&config, filter_name, experiments)?
    })
}

/// Validates a per-route override of the filter `filter_name`.
pub(crate) fn validate_per_route(
    bytes: &[u8],
    filter_name: &str,
    experiments: &Experiments,
) -> VResult<RbacConfig> {
    let per_route = filter_pb::RbacPerRoute::decode(bytes)
        .map_err(|e| ValidationError::new(format!("cannot decode RBACPerRoute: {e}")))?;
    match &per_route.rbac {
        Some(config) => Ok(RbacConfig {
            source: bytes.to_vec(),
            ..validate_config(config, filter_name, experiments)?
        }),
        // No config: the filter does nothing on this route.
        None => Ok(RbacConfig::default()),
    }
}

fn validate_config(
    config: &filter_pb::Rbac,
    filter_name: &str,
    experiments: &Experiments,
) -> VResult<RbacConfig> {
    if config.matcher.is_some() {
        bail!("RBAC matcher is not supported");
    }
    let Some(rules) = &config.rules else {
        return Ok(RbacConfig::default());
    };
    let action = rbac_pb::rbac::Action::try_from(rules.action)
        .map_err(|_| ValidationError::new(format!("unknown RBAC action {}", rules.action)))?;
    let mut names: Vec<&String> = rules.policies.keys().collect();
    names.sort();
    let mut translated = Vec::with_capacity(names.len());
    for name in names {
        let policy = &rules.policies[name];
        translated.push(policy_rule(name, policy).map_err(|e| e.at(format!("policy {name:?}")))?);
    }
    let mut policy = AuthorizationPolicy::new(filter_name);
    // Behind GRPC_EXPERIMENTAL_XDS_RBAC_AUDIT_LOGGING, as in C++.
    if let Some(options) = rules
        .audit_logging_options
        .as_ref()
        .filter(|_| experiments.rbac_audit_logging)
    {
        policy = audit_logging(options, policy).map_err(|e| e.at("audit_logging_options"))?;
    }
    let policy = match action {
        rbac_pb::rbac::Action::Log => return Ok(RbacConfig::default()),
        rbac_pb::rbac::Action::Allow => translated
            .into_iter()
            .fold(policy, AuthorizationPolicy::allow_rule),
        rbac_pb::rbac::Action::Deny => translated
            .into_iter()
            .fold(policy, AuthorizationPolicy::deny_rule)
            // Unnamed, so audit loggers see no matched rule (as C++).
            .allow_rule(
                Rule::new("")
                    .principal(Principal::Any)
                    .permission(Permission::Any),
            ),
    };
    Ok(RbacConfig {
        policy: Some(Arc::new(policy)),
        source: Vec::new(),
    })
}

/// The type of the built-in stdout audit logger's config.
const STDOUT_AUDIT_LOG_TYPE: &str = "envoy.extensions.rbac.audit_loggers.stream.v3.StdoutAuditLog";

/// Adds the audit condition and loggers of `options` to `policy` (gRFC A59),
/// as C++'s `XdsAuditLoggerRegistry` does: `StdoutAuditLog` is the built-in
/// `stdout_logger`; a logger in a `TypedStruct` is the registered factory
/// named by the last part of its type URL, with the struct as its config.
/// Any other logger, or one no factory has, is skipped when optional and
/// invalid otherwise; a config its factory refuses is always invalid.
fn audit_logging(
    options: &rbac_pb::rbac::AuditLoggingOptions,
    policy: AuthorizationPolicy,
) -> VResult<AuthorizationPolicy> {
    use rbac_pb::rbac::audit_logging_options::AuditCondition as Pb;
    let condition = match Pb::try_from(options.audit_condition) {
        Ok(Pb::None) => AuditCondition::None,
        Ok(Pb::OnDeny) => AuditCondition::OnDeny,
        Ok(Pb::OnAllow) => AuditCondition::OnAllow,
        Ok(Pb::OnDenyAndAllow) => AuditCondition::OnDenyAndAllow,
        Err(_) => bail!(
            "audit_condition: invalid audit condition {}",
            options.audit_condition
        ),
    };
    let mut policy = policy.audit_condition(condition);
    for (i, config) in options.logger_configs.iter().enumerate() {
        let at = |e: ValidationError| e.at(format!("logger_configs[{i}]"));
        if let Some(logger) = audit_logger(config).map_err(at)? {
            policy = policy.audit_logger(logger);
        }
    }
    Ok(policy)
}

/// One audit logger: `None` when it is unsupported and optional.
fn audit_logger(
    config: &rbac_pb::rbac::audit_logging_options::AuditLoggerConfig,
) -> VResult<Option<Arc<dyn AuditLogger>>> {
    let Some(any) = config
        .audit_logger
        .as_ref()
        .and_then(|e| e.typed_config.as_ref())
    else {
        bail!("audit_logger: no typed_config");
    };
    // The registered type and its config; a type that isn't built in and
    // isn't in a TypedStruct can't name a factory.
    let (name, json) = match type_name(&any.type_url) {
        STDOUT_AUDIT_LOG_TYPE => ("stdout_logger", serde_json::Map::new()),
        "xds.type.v3.TypedStruct" => {
            let ts: xds_type::TypedStruct = decode_msg(&any.value, "TypedStruct")?;
            let json = ts.value.as_ref().map(struct_json).unwrap_or_default();
            return registered(type_name(&ts.type_url), &json, config.is_optional);
        }
        "udpa.type.v1.TypedStruct" => {
            let ts: udpa_type::TypedStruct = decode_msg(&any.value, "TypedStruct")?;
            let json = ts.value.as_ref().map(struct_json).unwrap_or_default();
            return registered(type_name(&ts.type_url), &json, config.is_optional);
        }
        _ if config.is_optional => return Ok(None),
        other => bail!("unsupported audit logger type {other}"),
    };
    registered(name, &json, config.is_optional)
}

/// The logger of the registered factory `name`; `None` when no factory has
/// that name and the logger is optional.
fn registered(
    name: &str,
    json: &serde_json::Map<String, serde_json::Value>,
    optional: bool,
) -> VResult<Option<Arc<dyn AuditLogger>>> {
    match create_audit_logger(name, json).map_err(|e| ValidationError::new(e.to_string()))? {
        Some(logger) => Ok(Some(logger)),
        None if optional => Ok(None),
        None => bail!("unsupported audit logger type {name}"),
    }
}

fn policy_rule(name: &str, policy: &rbac_pb::Policy) -> VResult<Rule> {
    if policy.condition.is_some() || policy.checked_condition.is_some() {
        bail!("conditions are not supported");
    }
    if policy.cel_config.is_some() {
        bail!("cel_config is not supported");
    }
    if policy.permissions.is_empty() || policy.principals.is_empty() {
        bail!("a policy needs permissions and principals");
    }
    let mut rule = Rule::new(name);
    for (i, p) in policy.permissions.iter().enumerate() {
        rule = rule.permission(permission(p).map_err(|e| e.at(format!("permissions[{i}]")))?);
    }
    for (i, p) in policy.principals.iter().enumerate() {
        rule = rule.principal(principal(p).map_err(|e| e.at(format!("principals[{i}]")))?);
    }
    Ok(rule)
}

/// A permission that matches nothing.
fn never() -> Permission {
    Permission::Not(Box::new(Permission::Any))
}

// `metadata` and `source_ip` are deprecated in the protos, and still
// handled.
#[allow(deprecated)]
fn permission(p: &rbac_pb::Permission) -> VResult<Permission> {
    use rbac_pb::permission::Rule as R;
    Ok(match &p.rule {
        Some(R::AndRules(set)) => Permission::And(permissions(&set.rules)?),
        Some(R::OrRules(set)) => Permission::Or(permissions(&set.rules)?),
        Some(R::Any(_)) => Permission::Any,
        Some(R::Header(h)) => Permission::Header(header(h)?),
        Some(R::UrlPath(path)) => Permission::Path(path_matcher(path)?),
        Some(R::DestinationIp(c)) => Permission::DestinationIp(cidr(c)?),
        Some(R::DestinationPort(port)) => {
            let port = u16::try_from(*port)
                .map_err(|_| ValidationError::new(format!("destination port {port} too large")))?;
            Permission::DestinationPort(port)
        }
        Some(R::DestinationPortRange(range)) => {
            if range.start < 0 || range.end < range.start || range.end > 65536 {
                bail!(
                    "invalid destination port range {}..{}",
                    range.start,
                    range.end
                );
            }
            Permission::DestinationPortRange(range.start as u16, range.end as u32)
        }
        // A gRPC server has no metadata: it never matches.
        Some(R::Metadata(_)) => never(),
        Some(R::NotRule(not)) => Permission::Not(Box::new(permission(not)?)),
        // A gRPC server sees no server name: it is "".
        Some(R::RequestedServerName(m)) => {
            if StringMatcher::from_pb(m)?.matches("") {
                Permission::Any
            } else {
                never()
            }
        }
        Some(R::Matcher(_)) | Some(R::UriTemplate(_)) | Some(R::SourcedMetadata(_)) => {
            bail!("unsupported permission")
        }
        None => bail!("permission has no rule"),
    })
}

fn permissions(list: &[rbac_pb::Permission]) -> VResult<Vec<Permission>> {
    list.iter().map(permission).collect()
}

#[allow(deprecated)]
fn principal(p: &rbac_pb::Principal) -> VResult<Principal> {
    use rbac_pb::principal::Identifier as I;
    Ok(match &p.identifier {
        Some(I::AndIds(set)) => Principal::And(principals(&set.ids)?),
        Some(I::OrIds(set)) => Principal::Or(principals(&set.ids)?),
        Some(I::Any(_)) => Principal::Any,
        Some(I::Authenticated(a)) => Principal::Authenticated(
            a.principal_name
                .as_ref()
                .map(|m| StringMatcher::from_pb(m).map(string))
                .transpose()?,
        ),
        Some(I::SourceIp(c)) => Principal::SourceIp(cidr(c)?),
        Some(I::DirectRemoteIp(c)) => Principal::DirectRemoteIp(cidr(c)?),
        Some(I::RemoteIp(c)) => Principal::RemoteIp(cidr(c)?),
        Some(I::Header(h)) => Principal::Header(header(h)?),
        Some(I::UrlPath(path)) => Principal::Path(path_matcher(path)?),
        // A gRPC server has no metadata: it never matches.
        Some(I::Metadata(_)) => Principal::Not(Box::new(Principal::Any)),
        Some(I::NotId(not)) => Principal::Not(Box::new(principal(not)?)),
        Some(I::FilterState(_)) | Some(I::SourcedMetadata(_)) | Some(I::Custom(_)) => {
            bail!("unsupported principal")
        }
        None => bail!("principal has no identifier"),
    })
}

fn principals(list: &[rbac_pb::Principal]) -> VResult<Vec<Principal>> {
    list.iter().map(principal).collect()
}

/// An xDS string matcher, with its exact semantics.
fn string(m: StringMatcher) -> StringMatch {
    StringMatch::custom(move |s| m.matches(s))
}

fn path_matcher(path: &crate::pb::envoy::r#type::matcher::v3::PathMatcher) -> VResult<StringMatch> {
    use crate::pb::envoy::r#type::matcher::v3::path_matcher::Rule;
    match &path.rule {
        Some(Rule::Path(m)) => Ok(string(StringMatcher::from_pb(m)?)),
        None => bail!("path matcher has no rule"),
    }
}

fn header(h: &crate::pb::envoy::config::route::v3::HeaderMatcher) -> VResult<HeaderMatch> {
    let m = HeaderMatcher::from_pb(h)?;
    if m.name.starts_with("grpc-") || m.name == ":scheme" {
        bail!("header matcher for {:?} is not allowed", m.name);
    }
    use matcher::HeaderMatch as H;
    let name = m.name.as_str();
    let header = match m.matcher {
        H::Exact(s) => HeaderMatch::value(name, StringMatch::exact(s)),
        H::Regex(r) => HeaderMatch::value(name, StringMatch::custom(move |s| r.is_match(s))),
        H::Range { start, end } => HeaderMatch::range(name, start, end),
        H::Present(present) => HeaderMatch::present(name, present),
        H::Prefix(s) => HeaderMatch::value(name, StringMatch::prefix(s)),
        H::Suffix(s) => HeaderMatch::value(name, StringMatch::suffix(s)),
        H::Contains(s) => HeaderMatch::value(name, StringMatch::contains(s)),
        H::String(s) => HeaderMatch::value(name, string(s)),
    };
    Ok(header.invert(m.invert))
}

fn cidr(c: &core_pb::CidrRange) -> VResult<Cidr> {
    let ip: IpAddr = c
        .address_prefix
        .parse()
        .map_err(|_| ValidationError::new(format!("invalid address {:?}", c.address_prefix)))?;
    let bits = if ip.is_ipv4() { 32 } else { 128 };
    let len = c.prefix_len.unwrap_or(0).min(bits) as u8;
    Cidr::new(ip, len).map_err(|e| ValidationError::new(e.to_string()))
}

#[cfg(test)]
#[allow(deprecated)]
mod tests;

/// Configs for other modules' tests.
#[cfg(test)]
pub(crate) mod tests_support;
