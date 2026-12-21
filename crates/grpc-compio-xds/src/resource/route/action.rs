//! Routes: their match, action (forward to a cluster, weighted clusters, a cluster specifier plugin) and retry policy.

#[allow(clippy::wildcard_imports)]
use super::*;

/// A route, or `None` for a route the client skips (it uses features gRPC
/// ignores, such as query parameter matchers).
pub(super) fn validate_route(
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
    let filter_overrides =
        super::super::filter::overrides(&r.typed_per_filter_config, &ctx.experiments)?;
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

pub(super) fn validate_action(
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
                let o =
                    super::super::filter::overrides(&c.typed_per_filter_config, &ctx.experiments)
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
pub(super) fn auto_host_rewrite(r: &route_pb::Route) -> bool {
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

pub(super) fn validate_retry(p: &route_pb::RetryPolicy) -> VResult<RetryPolicy> {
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
