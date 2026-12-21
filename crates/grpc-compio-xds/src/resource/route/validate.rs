//! Validation of a RouteConfiguration and its virtual hosts.

#[allow(clippy::wildcard_imports)]
use super::*;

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

pub(super) fn validate_vhost(
    vh: route_pb::VirtualHost,
    plugins: &BTreeMap<String, ClusterSpecifierPlugin>,
    ignored_plugins: &BTreeSet<String>,
    ctx: &DecodeContext,
) -> VResult<VirtualHost> {
    for d in &vh.domains {
        validate_domain(d)?;
    }
    let filter_overrides =
        super::super::filter::overrides(&vh.typed_per_filter_config, &ctx.experiments)?;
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
