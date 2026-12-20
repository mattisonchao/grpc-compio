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
mod tests {
    use super::*;

    /// The filter as a client with every experiment guard on parses it.
    fn validate_filter(bytes: &[u8], name: &str) -> VResult<RbacConfig> {
        super::validate_filter(bytes, name, &Experiments::all())
    }

    fn validate_per_route(bytes: &[u8], name: &str) -> VResult<RbacConfig> {
        super::validate_per_route(bytes, name, &Experiments::all())
    }

    use crate::pb::envoy::config::route::v3 as route_pb;
    use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
    use grpc_compio::server::IncomingCall;

    fn exact(s: &str) -> matcher_pb::StringMatcher {
        matcher_pb::StringMatcher {
            match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(s.into())),
            ignore_case: false,
        }
    }

    fn path_perm(path: &str) -> rbac_pb::Permission {
        rbac_pb::Permission {
            rule: Some(rbac_pb::permission::Rule::UrlPath(
                matcher_pb::PathMatcher {
                    rule: Some(matcher_pb::path_matcher::Rule::Path(exact(path))),
                },
            )),
        }
    }

    fn any_principal() -> rbac_pb::Principal {
        rbac_pb::Principal {
            identifier: Some(rbac_pb::principal::Identifier::Any(true)),
        }
    }

    fn header_principal(name: &str, value: &str) -> rbac_pb::Principal {
        rbac_pb::Principal {
            identifier: Some(rbac_pb::principal::Identifier::Header(
                route_pb::HeaderMatcher {
                    name: name.into(),
                    header_match_specifier: Some(
                        route_pb::header_matcher::HeaderMatchSpecifier::ExactMatch(value.into()),
                    ),
                    ..Default::default()
                },
            )),
        }
    }

    fn policy(perms: Vec<rbac_pb::Permission>, ids: Vec<rbac_pb::Principal>) -> rbac_pb::Policy {
        rbac_pb::Policy {
            permissions: perms,
            principals: ids,
            ..Default::default()
        }
    }

    fn config(action: rbac_pb::rbac::Action, policies: Vec<(&str, rbac_pb::Policy)>) -> Vec<u8> {
        filter_pb::Rbac {
            rules: Some(rbac_pb::Rbac {
                action: action as i32,
                policies: policies
                    .into_iter()
                    .map(|(n, p)| (n.to_owned(), p))
                    .collect(),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec()
    }

    fn allowed(config: &RbacConfig, path: &str, headers: &[(&str, &str)]) -> bool {
        let mut request = http::Request::builder().uri(format!("http://svc{path}"));
        for (k, v) in headers {
            request = request.header(*k, *v);
        }
        let (head, ()) = request.body(()).unwrap().into_parts();
        match &config.policy {
            None => true,
            Some(policy) => policy.check(&IncomingCall::new(&head)).is_ok(),
        }
    }

    #[test]
    fn allow_takes_only_what_a_policy_matches() {
        let bytes = config(
            rbac_pb::rbac::Action::Allow,
            vec![
                (
                    "get",
                    policy(vec![path_perm("/a.S/Get")], vec![any_principal()]),
                ),
                (
                    "admin",
                    policy(
                        vec![rbac_pb::Permission {
                            rule: Some(rbac_pb::permission::Rule::Any(true)),
                        }],
                        vec![header_principal("x-user", "admin")],
                    ),
                ),
            ],
        );
        let c = validate_filter(&bytes, "rbac").unwrap();
        assert!(allowed(&c, "/a.S/Get", &[]));
        assert!(!allowed(&c, "/a.S/Put", &[]));
        assert!(allowed(&c, "/a.S/Put", &[("x-user", "admin")]));
    }

    #[test]
    fn deny_refuses_what_a_policy_matches_and_takes_the_rest() {
        let bytes = config(
            rbac_pb::rbac::Action::Deny,
            vec![(
                "no-put",
                policy(vec![path_perm("/a.S/Put")], vec![any_principal()]),
            )],
        );
        let c = validate_filter(&bytes, "rbac").unwrap();
        assert!(allowed(&c, "/a.S/Get", &[]));
        assert!(!allowed(&c, "/a.S/Put", &[]));
    }

    #[test]
    fn log_and_missing_rules_allow_everything() {
        let bytes = config(
            rbac_pb::rbac::Action::Log,
            vec![(
                "p",
                policy(vec![path_perm("/a.S/Put")], vec![any_principal()]),
            )],
        );
        assert!(validate_filter(&bytes, "rbac").unwrap().policy.is_none());
        let empty = filter_pb::Rbac::default().encode_to_vec();
        assert!(validate_filter(&empty, "rbac").unwrap().policy.is_none());
        let per_route = filter_pb::RbacPerRoute::default().encode_to_vec();
        assert!(
            validate_per_route(&per_route, "rbac")
                .unwrap()
                .policy
                .is_none()
        );
    }

    #[test]
    fn an_allow_config_with_no_policies_denies_everything() {
        let bytes = config(rbac_pb::rbac::Action::Allow, vec![]);
        let c = validate_filter(&bytes, "rbac").unwrap();
        assert!(!allowed(&c, "/a.S/Get", &[]));
    }

    #[test]
    fn invalid_configs() {
        let mut p = policy(vec![path_perm("/x")], vec![any_principal()]);
        p.condition = Some(Default::default());
        assert!(
            validate_filter(&config(rbac_pb::rbac::Action::Allow, vec![("p", p)]), "r").is_err()
        );
        let scheme = policy(
            vec![path_perm("/x")],
            vec![header_principal(":scheme", "http")],
        );
        let err = validate_filter(
            &config(rbac_pb::rbac::Action::Allow, vec![("p", scheme)]),
            "r",
        )
        .unwrap_err();
        assert!(err.message().contains(":scheme"), "{err}");
        let grpc = policy(
            vec![path_perm("/x")],
            vec![header_principal("grpc-foo", "1")],
        );
        assert!(
            validate_filter(
                &config(rbac_pb::rbac::Action::Allow, vec![("p", grpc)]),
                "r"
            )
            .is_err()
        );
        let no_principals = policy(vec![path_perm("/x")], vec![]);
        assert!(
            validate_filter(
                &config(rbac_pb::rbac::Action::Allow, vec![("p", no_principals)]),
                "r"
            )
            .is_err()
        );
        assert!(validate_filter(b"\xff\xff", "r").is_err());
    }

    #[test]
    fn metadata_never_matches_and_server_names_are_empty() {
        let metadata = rbac_pb::Permission {
            rule: Some(rbac_pb::permission::Rule::Metadata(Default::default())),
        };
        let sni = |name: &str| rbac_pb::Permission {
            rule: Some(rbac_pb::permission::Rule::RequestedServerName(exact(name))),
        };
        let c = |perm| {
            validate_filter(
                &config(
                    rbac_pb::rbac::Action::Allow,
                    vec![("p", policy(vec![perm], vec![any_principal()]))],
                ),
                "r",
            )
            .unwrap()
        };
        assert!(!allowed(&c(metadata), "/a.S/M", &[]));
        assert!(allowed(&c(sni("")), "/a.S/M", &[]));
        assert!(!allowed(&c(sni("a.example")), "/a.S/M", &[]));
    }

    fn header_matcher(
        name: &str,
        spec: route_pb::header_matcher::HeaderMatchSpecifier,
        invert: bool,
    ) -> rbac_pb::Principal {
        rbac_pb::Principal {
            identifier: Some(rbac_pb::principal::Identifier::Header(
                route_pb::HeaderMatcher {
                    name: name.into(),
                    header_match_specifier: Some(spec),
                    invert_match: invert,
                    ..Default::default()
                },
            )),
        }
    }

    fn any_permission() -> rbac_pb::Permission {
        rbac_pb::Permission {
            rule: Some(rbac_pb::permission::Rule::Any(true)),
        }
    }

    fn by_header(action: rbac_pb::rbac::Action, principal: rbac_pb::Principal) -> RbacConfig {
        validate_filter(
            &config(
                action,
                vec![("p", policy(vec![any_permission()], vec![principal]))],
            ),
            "r",
        )
        .unwrap()
    }

    /// A header the request doesn't have matches no value test, inverted or
    /// not; only presence tests see it absent (gRFC A41).
    #[test]
    fn a_header_the_request_lacks() {
        use route_pb::header_matcher::HeaderMatchSpecifier as S;
        let allow = |spec, invert| {
            by_header(
                rbac_pb::rbac::Action::Allow,
                header_matcher("x-unknown", spec, invert),
            )
        };
        let deny = |spec, invert| {
            by_header(
                rbac_pb::rbac::Action::Deny,
                header_matcher("x-unknown", spec, invert),
            )
        };
        let exact = || S::ExactMatch("v".into());
        assert!(!allowed(&allow(exact(), false), "/a.S/M", &[]));
        assert!(!allowed(&allow(exact(), true), "/a.S/M", &[]));
        assert!(allowed(&deny(exact(), false), "/a.S/M", &[]));
        assert!(allowed(&deny(exact(), true), "/a.S/M", &[]));
        // Presence: absent matches present_match == invert_match.
        assert!(!allowed(
            &allow(S::PresentMatch(true), false),
            "/a.S/M",
            &[]
        ));
        assert!(allowed(&allow(S::PresentMatch(true), true), "/a.S/M", &[]));
        assert!(allowed(
            &allow(S::PresentMatch(false), false),
            "/a.S/M",
            &[]
        ));
        assert!(allowed(
            &allow(exact(), false),
            "/a.S/M",
            &[("x-unknown", "v")]
        ));
    }

    /// `te` is the transport's: RBAC never sees it (gRFC A41).
    #[test]
    fn te_is_never_seen() {
        use route_pb::header_matcher::HeaderMatchSpecifier as S;
        let c = by_header(
            rbac_pb::rbac::Action::Deny,
            header_matcher("te", S::PresentMatch(true), false),
        );
        assert!(allowed(&c, "/a.S/M", &[("te", "trailers")]));
    }

    /// `:authority` and `host` are one header to RBAC.
    #[test]
    fn authority_and_host_are_the_same() {
        use route_pb::header_matcher::HeaderMatchSpecifier as S;
        for name in [":authority", "host"] {
            let c = by_header(
                rbac_pb::rbac::Action::Allow,
                header_matcher(name, S::ExactMatch("svc".into()), false),
            );
            assert!(allowed(&c, "/a.S/M", &[]), "{name}");
        }
    }

    #[test]
    fn shadow_rules_are_ignored() {
        let mut filter = filter_pb::Rbac::decode(
            config(
                rbac_pb::rbac::Action::Allow,
                vec![("p", policy(vec![any_permission()], vec![any_principal()]))],
            )
            .as_slice(),
        )
        .unwrap();
        filter.shadow_rules = Some(rbac_rules_deny_all());
        let c = validate_filter(&filter.encode_to_vec(), "r").unwrap();
        assert!(allowed(&c, "/a.S/M", &[]));
    }

    fn rbac_rules_deny_all() -> rbac_pb::Rbac {
        rbac_pb::Rbac {
            action: rbac_pb::rbac::Action::Deny as i32,
            policies: [(
                "all".to_owned(),
                policy(vec![any_permission()], vec![any_principal()]),
            )]
            .into(),
            ..Default::default()
        }
    }

    #[test]
    fn deny_with_no_policies_allows_everything() {
        let c = validate_filter(&config(rbac_pb::rbac::Action::Deny, vec![]), "r").unwrap();
        assert!(allowed(&c, "/a.S/M", &[]));
    }

    #[test]
    fn port_ranges_must_be_ranges() {
        let range = |start, end| rbac_pb::Permission {
            rule: Some(rbac_pb::permission::Rule::DestinationPortRange(
                crate::pb::envoy::r#type::v3::Int32Range { start, end },
            )),
        };
        let check = |p| {
            validate_filter(
                &config(
                    rbac_pb::rbac::Action::Allow,
                    vec![("p", policy(vec![p], vec![any_principal()]))],
                ),
                "r",
            )
        };
        assert!(check(range(80, 90)).is_ok());
        assert!(check(range(90, 80)).is_err());
        assert!(check(range(-1, 80)).is_err());
        assert!(check(range(1, 70000)).is_err());
        let port = rbac_pb::Permission {
            rule: Some(rbac_pb::permission::Rule::DestinationPort(70000)),
        };
        assert!(check(port).is_err());
    }

    #[test]
    fn unsupported_matchers_are_refused() {
        let unsupported = rbac_pb::Principal {
            identifier: Some(rbac_pb::principal::Identifier::FilterState(
                Default::default(),
            )),
        };
        let bytes = config(
            rbac_pb::rbac::Action::Allow,
            vec![("p", policy(vec![any_permission()], vec![unsupported]))],
        );
        assert!(validate_filter(&bytes, "r").is_err());
        let matcher = filter_pb::Rbac {
            matcher: Some(Default::default()),
            ..Default::default()
        };
        assert!(validate_filter(&matcher.encode_to_vec(), "r").is_err());
    }

    /// An ALLOW config whose one policy has `perm` and any principal.
    fn with_permission(perm: rbac_pb::Permission) -> VResult<RbacConfig> {
        validate_filter(
            &config(
                rbac_pb::rbac::Action::Allow,
                vec![("p", policy(vec![perm], vec![any_principal()]))],
            ),
            "r",
        )
    }

    /// An ALLOW config whose one policy has any permission and `id`.
    fn with_principal(id: rbac_pb::Principal) -> VResult<RbacConfig> {
        validate_filter(
            &config(
                rbac_pb::rbac::Action::Allow,
                vec![("p", policy(vec![any_permission()], vec![id]))],
            ),
            "r",
        )
    }

    fn perm(rule: rbac_pb::permission::Rule) -> rbac_pb::Permission {
        rbac_pb::Permission { rule: Some(rule) }
    }

    fn id(identifier: rbac_pb::principal::Identifier) -> rbac_pb::Principal {
        rbac_pb::Principal {
            identifier: Some(identifier),
        }
    }

    fn cidr_pb(ip: &str, len: u32) -> core_pb::CidrRange {
        core_pb::CidrRange {
            address_prefix: ip.into(),
            prefix_len: Some(len),
        }
    }

    fn err_of(r: VResult<RbacConfig>) -> String {
        match r {
            Ok(c) => panic!("accepted {c:?}"),
            Err(e) => e.to_string(),
        }
    }

    /// Two configs are equal when their bytes are, whatever the policy.
    #[test]
    fn configs_compare_by_their_source() {
        let a = config(
            rbac_pb::rbac::Action::Allow,
            vec![("p", policy(vec![path_perm("/a")], vec![any_principal()]))],
        );
        let b = config(
            rbac_pb::rbac::Action::Allow,
            vec![("p", policy(vec![path_perm("/b")], vec![any_principal()]))],
        );
        assert_eq!(
            validate_filter(&a, "r").unwrap(),
            validate_filter(&a, "other").unwrap()
        );
        assert_ne!(
            validate_filter(&a, "r").unwrap(),
            validate_filter(&b, "r").unwrap()
        );
    }

    /// An override that doesn't decode, an unknown action and a CEL config
    /// are refused.
    #[test]
    fn undecodable_or_unknown_configs_are_refused() {
        let err = validate_per_route(b"\xff\xff", "r").unwrap_err();
        assert!(
            err.message().contains("cannot decode RBACPerRoute"),
            "{err}"
        );
        let mut unknown =
            filter_pb::Rbac::decode(config(rbac_pb::rbac::Action::Allow, vec![]).as_slice())
                .unwrap();
        unknown.rules.as_mut().unwrap().action = 9;
        let err = validate_filter(&unknown.encode_to_vec(), "r").unwrap_err();
        assert!(err.message().contains("unknown RBAC action 9"), "{err}");
        let mut cel = policy(vec![path_perm("/x")], vec![any_principal()]);
        cel.cel_config = Some(Default::default());
        let err = validate_filter(&config(rbac_pb::rbac::Action::Allow, vec![("p", cel)]), "r")
            .unwrap_err();
        assert!(
            err.to_string().contains("cel_config is not supported"),
            "{err}"
        );
    }

    /// A per-route override with a config validates it like the filter's.
    #[test]
    fn a_per_route_override_takes_its_config() {
        let bytes = filter_pb::RbacPerRoute {
            rbac: Some(filter_pb::Rbac {
                rules: Some(rbac_rules_deny_all()),
                ..Default::default()
            }),
        }
        .encode_to_vec();
        let c = validate_per_route(&bytes, "r").unwrap();
        assert!(!allowed(&c, "/a.S/M", &[]));
    }

    /// And, Or and Not combine permissions as their names say.
    #[test]
    fn permission_sets_and_negation() {
        use rbac_pb::permission::{Rule as R, Set};
        let and = with_permission(perm(R::AndRules(Set {
            rules: vec![path_perm("/a.S/M"), any_permission()],
        })))
        .unwrap();
        assert!(allowed(&and, "/a.S/M", &[]));
        assert!(!allowed(&and, "/a.S/N", &[]));
        let or = with_permission(perm(R::OrRules(Set {
            rules: vec![path_perm("/a.S/M"), path_perm("/a.S/N")],
        })))
        .unwrap();
        assert!(allowed(&or, "/a.S/N", &[]));
        assert!(!allowed(&or, "/a.S/O", &[]));
        let not = with_permission(perm(R::NotRule(Box::new(path_perm("/a.S/M"))))).unwrap();
        assert!(!allowed(&not, "/a.S/M", &[]));
        assert!(allowed(&not, "/a.S/N", &[]));
        // An invalid member invalidates the set.
        let err = err_of(with_permission(perm(R::OrRules(Set {
            rules: vec![perm(R::Matcher(Default::default()))],
        }))));
        assert!(err.contains("unsupported permission"), "{err}");
    }

    /// Header permissions match like header principals.
    #[test]
    fn header_permissions() {
        use route_pb::header_matcher::HeaderMatchSpecifier as S;
        let rbac_pb::Principal {
            identifier: Some(rbac_pb::principal::Identifier::Header(h)),
        } = header_matcher("x-user", S::ExactMatch("admin".into()), false)
        else {
            unreachable!()
        };
        let c = with_permission(perm(rbac_pb::permission::Rule::Header(h))).unwrap();
        assert!(allowed(&c, "/a.S/M", &[("x-user", "admin")]));
        assert!(!allowed(&c, "/a.S/M", &[("x-user", "guest")]));
    }

    /// Destination address and port permissions validate; a call with no
    /// connection addresses matches none of them.
    #[test]
    fn destination_permissions() {
        use rbac_pb::permission::Rule as R;
        for rule in [
            R::DestinationIp(cidr_pb("10.0.0.0", 8)),
            R::DestinationIp(cidr_pb("::1", 128)),
            R::DestinationPort(443),
        ] {
            let c = with_permission(perm(rule.clone())).unwrap();
            assert!(!allowed(&c, "/a.S/M", &[]), "{rule:?}");
        }
        let err = err_of(with_permission(perm(R::DestinationIp(cidr_pb("x", 8)))));
        assert!(err.contains("invalid address \"x\""), "{err}");
    }

    /// Permissions a gRPC server can't evaluate, or with no rule, are
    /// refused.
    #[test]
    fn unsupported_or_empty_permissions_are_refused() {
        use rbac_pb::permission::Rule as R;
        for rule in [
            Some(R::Matcher(Default::default())),
            Some(R::UriTemplate(Default::default())),
            Some(R::SourcedMetadata(Default::default())),
        ] {
            let err = err_of(with_permission(rbac_pb::Permission { rule }));
            assert!(err.contains("unsupported permission"), "{err}");
        }
        let err = err_of(with_permission(rbac_pb::Permission { rule: None }));
        assert!(err.contains("permission has no rule"), "{err}");
        let err = err_of(with_permission(perm(R::UrlPath(matcher_pb::PathMatcher {
            rule: None,
        }))));
        assert!(err.contains("path matcher has no rule"), "{err}");
    }

    /// And, Or and Not combine principals as their names say.
    #[test]
    fn principal_sets_and_negation() {
        use rbac_pb::principal::{Identifier as I, Set};
        let and = with_principal(id(I::AndIds(Set {
            ids: vec![header_principal("x-a", "1"), header_principal("x-b", "2")],
        })))
        .unwrap();
        assert!(allowed(&and, "/a.S/M", &[("x-a", "1"), ("x-b", "2")]));
        assert!(!allowed(&and, "/a.S/M", &[("x-a", "1")]));
        let or = with_principal(id(I::OrIds(Set {
            ids: vec![header_principal("x-a", "1"), header_principal("x-b", "2")],
        })))
        .unwrap();
        assert!(allowed(&or, "/a.S/M", &[("x-b", "2")]));
        assert!(!allowed(&or, "/a.S/M", &[]));
        let not = with_principal(id(I::NotId(Box::new(header_principal("x-a", "1"))))).unwrap();
        assert!(!allowed(&not, "/a.S/M", &[("x-a", "1")]));
        assert!(allowed(&not, "/a.S/M", &[]));
        let err = err_of(with_principal(id(I::AndIds(Set {
            ids: vec![rbac_pb::Principal { identifier: None }],
        }))));
        assert!(err.contains("principal has no identifier"), "{err}");
    }

    /// Path principals match the call's path.
    #[test]
    fn path_principals() {
        let c = with_principal(id(rbac_pb::principal::Identifier::UrlPath(
            matcher_pb::PathMatcher {
                rule: Some(matcher_pb::path_matcher::Rule::Path(exact("/a.S/M"))),
            },
        )))
        .unwrap();
        assert!(allowed(&c, "/a.S/M", &[]));
        assert!(!allowed(&c, "/a.S/N", &[]));
    }

    /// A plaintext call is not authenticated, with or without a principal
    /// name.
    #[test]
    fn authenticated_principals_need_tls() {
        use rbac_pb::principal::{Authenticated, Identifier as I};
        for name in [None, Some(exact("spiffe://a"))] {
            let c = with_principal(id(I::Authenticated(Authenticated {
                principal_name: name.clone(),
            })))
            .unwrap();
            assert!(!allowed(&c, "/a.S/M", &[]), "{name:?}");
        }
        let invalid = matcher_pb::StringMatcher {
            match_pattern: None,
            ignore_case: false,
        };
        assert!(
            with_principal(id(I::Authenticated(Authenticated {
                principal_name: Some(invalid),
            })))
            .is_err()
        );
    }

    /// Source address principals validate (IPv4 and IPv6, a too long prefix
    /// clamped); a call with no connection addresses matches none of them,
    /// and their negation matches it.
    #[test]
    fn source_address_principals() {
        use rbac_pb::principal::Identifier as I;
        for identifier in [
            I::SourceIp(cidr_pb("10.0.0.0", 8)),
            I::DirectRemoteIp(cidr_pb("2001:db8::", 32)),
            I::RemoteIp(cidr_pb("10.0.0.1", 99)),
            I::RemoteIp(core_pb::CidrRange {
                address_prefix: "::".into(),
                prefix_len: None,
            }),
        ] {
            let c = with_principal(id(identifier.clone())).unwrap();
            assert!(!allowed(&c, "/a.S/M", &[]), "{identifier:?}");
            let not = with_principal(id(I::NotId(Box::new(id(identifier))))).unwrap();
            assert!(allowed(&not, "/a.S/M", &[]));
        }
        let err = err_of(with_principal(id(I::SourceIp(cidr_pb("10.0.0", 8)))));
        assert!(err.contains("invalid address"), "{err}");
    }

    /// A metadata principal never matches: a gRPC server has no metadata.
    #[test]
    fn metadata_principals_never_match() {
        let c = with_principal(id(rbac_pb::principal::Identifier::Metadata(
            Default::default(),
        )))
        .unwrap();
        assert!(!allowed(&c, "/a.S/M", &[]));
    }

    /// Principals a gRPC server has no data for, or with no identifier, are
    /// refused.
    #[test]
    fn unsupported_or_empty_principals_are_refused() {
        use rbac_pb::principal::Identifier as I;
        for identifier in [
            I::SourcedMetadata(Default::default()),
            I::Custom(Default::default()),
        ] {
            let err = err_of(with_principal(id(identifier)));
            assert!(err.contains("unsupported principal"), "{err}");
        }
        let err = err_of(with_principal(rbac_pb::Principal { identifier: None }));
        assert!(err.contains("principal has no identifier"), "{err}");
    }

    /// Every kind of header matcher, each matching and not.
    #[test]
    fn header_matcher_kinds() {
        use route_pb::header_matcher::HeaderMatchSpecifier as S;
        let cases: Vec<(S, &str, &str)> = vec![
            (
                S::SafeRegexMatch(matcher_pb::RegexMatcher {
                    regex: "a+b".into(),
                    ..Default::default()
                }),
                "aab",
                "abc",
            ),
            (
                S::RangeMatch(crate::pb::envoy::r#type::v3::Int64Range { start: 10, end: 20 }),
                "15",
                "20",
            ),
            (S::PrefixMatch("pre".into()), "prefix", "suffix"),
            (S::SuffixMatch("fix".into()), "suffix", "fixed"),
            (S::ContainsMatch("mid".into()), "amidst", "muddle"),
            (
                S::StringMatch(matcher_pb::StringMatcher {
                    match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(
                        "Exact".into(),
                    )),
                    ignore_case: true,
                }),
                "exact",
                "inexact",
            ),
        ];
        for (spec, yes, no) in cases {
            let c = with_principal(header_matcher("x-h", spec.clone(), false)).unwrap();
            assert!(allowed(&c, "/a.S/M", &[("x-h", yes)]), "{spec:?} {yes}");
            assert!(!allowed(&c, "/a.S/M", &[("x-h", no)]), "{spec:?} {no}");
        }
        // An invalid header matcher is refused.
        assert!(
            with_principal(header_matcher(
                "x-h",
                S::SafeRegexMatch(matcher_pb::RegexMatcher {
                    regex: "(".into(),
                    ..Default::default()
                }),
                false,
            ))
            .is_err()
        );
    }

    /// An invalid member anywhere in a permission or principal tree makes
    /// the config invalid.
    #[test]
    fn nested_invalid_rules_are_refused() {
        use rbac_pb::permission::{Rule as R, Set as PSet};
        use rbac_pb::principal::{Identifier as I, Set as ISet};
        use route_pb::header_matcher::HeaderMatchSpecifier as S;
        let empty = || rbac_pb::Permission { rule: None };
        let no_id = || rbac_pb::Principal { identifier: None };
        let invalid_string = || matcher_pb::StringMatcher {
            match_pattern: None,
            ignore_case: false,
        };
        let bad_regex = || {
            header_matcher(
                "x-h",
                S::SafeRegexMatch(matcher_pb::RegexMatcher {
                    regex: "(".into(),
                    ..Default::default()
                }),
                false,
            )
        };
        let rbac_pb::Principal {
            identifier: Some(I::Header(bad_header)),
        } = bad_regex()
        else {
            unreachable!()
        };
        let bad_path = || matcher_pb::PathMatcher {
            rule: Some(matcher_pb::path_matcher::Rule::Path(invalid_string())),
        };
        for p in [
            perm(R::AndRules(PSet {
                rules: vec![empty()],
            })),
            perm(R::NotRule(Box::new(empty()))),
            perm(R::Header(bad_header)),
            perm(R::RequestedServerName(invalid_string())),
            perm(R::UrlPath(bad_path())),
        ] {
            assert!(with_permission(p.clone()).is_err(), "{p:?}");
        }
        for i in [
            id(I::OrIds(ISet { ids: vec![no_id()] })),
            id(I::NotId(Box::new(no_id()))),
            id(I::DirectRemoteIp(cidr_pb("bad", 8))),
            id(I::RemoteIp(cidr_pb("bad", 8))),
            id(I::UrlPath(bad_path())),
        ] {
            assert!(with_principal(i.clone()).is_err(), "{i:?}");
        }
        // The same in a per-route override.
        let bytes = filter_pb::RbacPerRoute {
            rbac: Some(filter_pb::Rbac {
                matcher: Some(Default::default()),
                ..Default::default()
            }),
        }
        .encode_to_vec();
        let err = validate_per_route(&bytes, "r").unwrap_err();
        assert!(err.message().contains("matcher is not supported"), "{err}");
    }

    // --- Audit logging (gRFC A59) -------------------------------------------

    use grpc_compio::authz::{AuditContext, AuditLoggerFactory, register_audit_logger_factory};
    use std::sync::Mutex;

    type Seen = Arc<Mutex<Vec<(String, Option<String>, bool, String)>>>;

    /// Records each decision with its config's `tag`.
    struct Tagged(Seen, String);

    impl AuditLogger for Tagged {
        fn log(&self, c: &AuditContext<'_>) {
            self.0.lock().unwrap().push((
                c.rpc_method().to_owned(),
                c.matched_rule().map(str::to_owned),
                c.is_authorized(),
                self.1.clone(),
            ));
        }
    }

    /// Builds `Tagged` loggers; a config without a string `tag` is refused.
    struct TaggedFactory(Seen, &'static str);

    impl AuditLoggerFactory for TaggedFactory {
        fn name(&self) -> &str {
            self.1
        }

        fn create(
            &self,
            config: &serde_json::Map<String, serde_json::Value>,
        ) -> Result<Arc<dyn AuditLogger>, Box<dyn std::error::Error + Send + Sync>> {
            match config.get("tag") {
                Some(serde_json::Value::String(tag)) => {
                    Ok(Arc::new(Tagged(self.0.clone(), tag.clone())))
                }
                _ => Err("no tag".into()),
            }
        }
    }

    fn tag_struct(tag: Option<&str>) -> Option<prost_types::Struct> {
        Some(prost_types::Struct {
            fields: tag
                .map(|tag| {
                    (
                        "tag".to_owned(),
                        prost_types::Value {
                            kind: Some(prost_types::value::Kind::StringValue(tag.into())),
                        },
                    )
                })
                .into_iter()
                .collect(),
        })
    }

    fn logger(
        any: prost_types::Any,
        optional: bool,
    ) -> rbac_pb::rbac::audit_logging_options::AuditLoggerConfig {
        rbac_pb::rbac::audit_logging_options::AuditLoggerConfig {
            audit_logger: Some(core_pb::TypedExtensionConfig {
                name: "logger".into(),
                typed_config: Some(any),
            }),
            is_optional: optional,
        }
    }

    fn xds_struct(type_name: &str, tag: Option<&str>) -> prost_types::Any {
        crate::resource::testutil::any(
            "xds.type.v3.TypedStruct",
            &xds_type::TypedStruct {
                type_url: format!("type.googleapis.com/{type_name}"),
                value: tag_struct(tag),
            },
        )
    }

    fn udpa_struct(type_name: &str, tag: Option<&str>) -> prost_types::Any {
        crate::resource::testutil::any(
            "udpa.type.v1.TypedStruct",
            &udpa_type::TypedStruct {
                type_url: format!("type.googleapis.com/{type_name}"),
                value: tag_struct(tag),
            },
        )
    }

    fn stdout() -> prost_types::Any {
        prost_types::Any {
            type_url: format!("type.googleapis.com/{STDOUT_AUDIT_LOG_TYPE}"),
            value: Vec::new(),
        }
    }

    fn audited(
        action: rbac_pb::rbac::Action,
        condition: i32,
        loggers: Vec<rbac_pb::rbac::audit_logging_options::AuditLoggerConfig>,
    ) -> VResult<RbacConfig> {
        audited_with(action, condition, loggers, &Experiments::all())
    }

    fn audited_with(
        action: rbac_pb::rbac::Action,
        condition: i32,
        loggers: Vec<rbac_pb::rbac::audit_logging_options::AuditLoggerConfig>,
        experiments: &Experiments,
    ) -> VResult<RbacConfig> {
        let bytes = filter_pb::Rbac {
            rules: Some(rbac_pb::Rbac {
                action: action as i32,
                policies: [(
                    "p".to_owned(),
                    policy(vec![path_perm("/a.S/Hit")], vec![any_principal()]),
                )]
                .into(),
                audit_logging_options: Some(rbac_pb::rbac::AuditLoggingOptions {
                    audit_condition: condition,
                    logger_configs: loggers,
                }),
            }),
            ..Default::default()
        }
        .encode_to_vec();
        super::validate_filter(&bytes, "authz", experiments)
    }

    const ON_DENY_AND_ALLOW: i32 = 3;

    /// TypedStruct loggers come from the registry with their struct as
    /// config; StdoutAuditLog is the built-in stdout logger. A DENY config's
    /// "the rest is allowed" names no rule.
    #[test]
    fn audit_loggers_from_the_registry() {
        use rbac_pb::rbac::Action;
        let seen = Seen::default();
        register_audit_logger_factory(TaggedFactory(seen.clone(), "xds_rbac_tests.Tagged"));
        let take = || std::mem::take(&mut *seen.lock().unwrap());

        let deny = audited(
            Action::Deny,
            ON_DENY_AND_ALLOW,
            vec![
                logger(xds_struct("xds_rbac_tests.Tagged", Some("xds")), false),
                logger(udpa_struct("xds_rbac_tests.Tagged", Some("udpa")), false),
                logger(stdout(), false),
            ],
        )
        .unwrap();
        assert!(!allowed(&deny, "/a.S/Hit", &[]));
        assert!(allowed(&deny, "/a.S/Miss", &[]));
        let hit = |tag: &str| {
            (
                "/a.S/Hit".to_owned(),
                Some("p".to_owned()),
                false,
                tag.to_owned(),
            )
        };
        let miss = |tag: &str| ("/a.S/Miss".to_owned(), None, true, tag.to_owned());
        assert_eq!(take(), [hit("xds"), hit("udpa"), miss("xds"), miss("udpa")]);

        // ON_ALLOW on an ALLOW config: only what a policy matches.
        let allow = audited(
            Action::Allow,
            2,
            vec![logger(
                xds_struct("xds_rbac_tests.Tagged", Some("a")),
                false,
            )],
        )
        .unwrap();
        assert!(allowed(&allow, "/a.S/Hit", &[]));
        assert!(!allowed(&allow, "/a.S/Miss", &[]));
        assert_eq!(
            take(),
            [(
                "/a.S/Hit".to_owned(),
                Some("p".to_owned()),
                true,
                "a".to_owned()
            )]
        );

        // NONE, and ON_DENY.
        let none = audited(
            Action::Allow,
            0,
            vec![logger(
                xds_struct("xds_rbac_tests.Tagged", Some("n")),
                false,
            )],
        )
        .unwrap();
        assert!(allowed(&none, "/a.S/Hit", &[]));
        assert!(!allowed(&none, "/a.S/Miss", &[]));
        let on_deny = audited(
            Action::Allow,
            1,
            vec![logger(
                xds_struct("xds_rbac_tests.Tagged", Some("d")),
                false,
            )],
        )
        .unwrap();
        assert!(allowed(&on_deny, "/a.S/Hit", &[]));
        assert!(!allowed(&on_deny, "/a.S/Miss", &[]));
        assert_eq!(
            take(),
            [("/a.S/Miss".to_owned(), None, false, "d".to_owned())]
        );
    }

    /// Without GRPC_EXPERIMENTAL_XDS_RBAC_AUDIT_LOGGING the options are
    /// ignored, as in C++: nothing logs, and loggers that would be refused
    /// aren't even looked at.
    #[test]
    fn audit_logging_needs_its_guard() {
        use rbac_pb::rbac::Action;
        let seen = Seen::default();
        register_audit_logger_factory(TaggedFactory(seen.clone(), "xds_rbac_tests.Guarded"));
        let off = Experiments::default();
        let config = audited_with(
            Action::Allow,
            ON_DENY_AND_ALLOW,
            vec![logger(
                xds_struct("xds_rbac_tests.Guarded", Some("g")),
                false,
            )],
            &off,
        )
        .unwrap();
        assert!(allowed(&config, "/a.S/Hit", &[]));
        assert!(!allowed(&config, "/a.S/Miss", &[]));
        assert!(seen.lock().unwrap().is_empty());
        let unknown = logger(xds_struct("xds_rbac_tests.Nowhere", None), false);
        assert!(audited_with(Action::Allow, 9, vec![unknown], &off).is_ok());
    }

    /// Unsupported loggers: skipped when optional, refused otherwise. A
    /// config the factory refuses is refused even when optional.
    #[test]
    fn unsupported_audit_loggers() {
        use rbac_pb::rbac::Action;
        register_audit_logger_factory(TaggedFactory(Seen::default(), "xds_rbac_tests.Picky"));
        let refused = |loggers, condition| match audited(Action::Allow, condition, loggers) {
            Ok(_) => panic!("accepted"),
            Err(e) => e.to_string(),
        };
        let other = || {
            crate::resource::testutil::any(
                "google.protobuf.Struct",
                &prost_types::Struct::default(),
            )
        };
        // Skipped when optional.
        for any in [
            other(),
            xds_struct("xds_rbac_tests.Unknown", None),
            udpa_struct("xds_rbac_tests.Unknown", None),
        ] {
            audited(Action::Allow, ON_DENY_AND_ALLOW, vec![logger(any, true)]).unwrap();
        }
        let message = refused(vec![logger(other(), false)], ON_DENY_AND_ALLOW);
        assert!(
            message.contains("unsupported audit logger type google.protobuf.Struct"),
            "{message}"
        );
        let message = refused(
            vec![logger(xds_struct("xds_rbac_tests.Unknown", None), false)],
            ON_DENY_AND_ALLOW,
        );
        assert!(
            message.contains("unsupported audit logger type xds_rbac_tests.Unknown"),
            "{message}"
        );
        let message = refused(
            vec![logger(xds_struct("xds_rbac_tests.Picky", None), true)],
            ON_DENY_AND_ALLOW,
        );
        assert!(message.contains("refused its config: no tag"), "{message}");
        let message = refused(vec![], 9);
        assert!(message.contains("invalid audit condition 9"), "{message}");
        let no_config = rbac_pb::rbac::audit_logging_options::AuditLoggerConfig {
            audit_logger: Some(core_pb::TypedExtensionConfig::default()),
            is_optional: true,
        };
        let message = refused(vec![no_config], ON_DENY_AND_ALLOW);
        assert!(message.contains("no typed_config"), "{message}");
        let bad_struct = prost_types::Any {
            type_url: "type.googleapis.com/xds.type.v3.TypedStruct".into(),
            value: vec![0xff],
        };
        let message = refused(vec![logger(bad_struct, true)], ON_DENY_AND_ALLOW);
        assert!(message.contains("cannot decode TypedStruct"), "{message}");
    }

    #[test]
    fn structs_become_json() {
        use prost_types::value::Kind;
        let value = |kind| prost_types::Value { kind: Some(kind) };
        let s = prost_types::Struct {
            fields: [
                ("n".to_owned(), value(Kind::NumberValue(1.5))),
                ("inf".to_owned(), value(Kind::NumberValue(f64::INFINITY))),
                ("s".to_owned(), value(Kind::StringValue("x".into()))),
                ("b".to_owned(), value(Kind::BoolValue(true))),
                ("null".to_owned(), value(Kind::NullValue(0))),
                ("unset".to_owned(), prost_types::Value { kind: None }),
                (
                    "list".to_owned(),
                    value(Kind::ListValue(prost_types::ListValue {
                        values: vec![value(Kind::StructValue(prost_types::Struct::default()))],
                    })),
                ),
            ]
            .into(),
        };
        assert_eq!(
            serde_json::Value::Object(struct_json(&s)),
            serde_json::json!({
                "n": 1.5, "inf": null, "s": "x", "b": true, "null": null, "unset": null,
                "list": [{}]
            })
        );
    }
}

/// Configs for other modules' tests.
#[cfg(test)]
pub(crate) mod tests_support {
    use super::*;

    /// A DENY config for these paths.
    pub(crate) fn deny(paths: &[&str]) -> RbacConfig {
        let rules = crate::server::listener::tests::rbac_rules(true, paths);
        let bytes = filter_pb::Rbac {
            rules: Some(rules),
            ..Default::default()
        }
        .encode_to_vec();
        validate_filter(&bytes, "authz", &Experiments::default()).unwrap()
    }
}
