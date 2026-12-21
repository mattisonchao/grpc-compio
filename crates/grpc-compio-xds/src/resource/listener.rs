//! LDS: client-side listeners ([gRFC A27], filters from [gRFC A39],
//! `max_stream_duration` from [gRFC A31]).
//!
//! [gRFC A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
//! [gRFC A31]: https://github.com/grpc/proposal/blob/master/A31-xds-timeout-support-and-config-selector.md
//! [gRFC A39]: https://github.com/grpc/proposal/blob/master/A39-xds-http-filters.md

use std::collections::HashSet;
use std::time::Duration;

use super::route::{self, RouteConfiguration};
use super::{
    DecodeContext, VResult, ValidationError, bail, check_config_source, decode_msg, duration,
    extension_type,
};
use crate::pb::envoy::config::listener::v3 as listener_pb;
use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;

const HCM_TYPE: &str =
    "envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager";
#[cfg(test)]
use super::filter::ROUTER_TYPE;

/// A validated client-side listener.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Listener {
    /// The resource name.
    pub name: String,
    /// The `HttpConnectionManager` in its `api_listener`.
    pub http_connection_manager: HttpConnectionManager,
}

/// The parts of an `HttpConnectionManager` a gRPC client uses.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HttpConnectionManager {
    /// Where the routes come from.
    pub route_config: RouteSource,
    /// The HTTP filters, in order. The last one is the router.
    pub http_filters: Vec<HttpFilter>,
    /// The default limit on a call's duration, from
    /// `common_http_protocol_options.max_stream_duration`.
    pub max_stream_duration: Option<Duration>,
}

/// Where a listener's routes come from.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum RouteSource {
    /// An RDS resource with this name.
    Rds(String),
    /// Routes inside the listener.
    Inline(RouteConfiguration),
}

/// One HTTP filter.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HttpFilter {
    /// The filter instance's name, unique in the listener.
    pub name: String,
    /// What the filter is.
    pub config: HttpFilterConfig,
}

pub use super::filter::HttpFilterConfig;

/// Decodes a listener of either kind: a server-side listener (an `address`
/// and no `api_listener`, gRFC A36) as a
/// [`ServerListener`](crate::server::listener::ServerListener), any other as
/// a client-side [`Listener`].
pub(crate) fn decode_any(
    bytes: &[u8],
    ctx: &DecodeContext,
) -> VResult<(String, VResult<super::AnyResource>)> {
    let l: listener_pb::Listener = decode_msg(bytes, "Listener")?;
    let name = l.name.clone();
    if l.api_listener.is_none() && l.address.is_some() {
        let server = crate::server::listener::validate(l, ctx);
        return Ok((
            name,
            server.map(|s| std::rc::Rc::new(s) as super::AnyResource),
        ));
    }
    Ok((
        name,
        validate(l, ctx).map(|c| std::rc::Rc::new(c) as super::AnyResource),
    ))
}

#[cfg(test)]
pub(crate) fn decode(bytes: &[u8], ctx: &DecodeContext) -> VResult<(String, VResult<Listener>)> {
    let l: listener_pb::Listener = decode_msg(bytes, "Listener")?;
    let name = l.name.clone();
    Ok((name, validate(l, ctx)))
}

fn validate(l: listener_pb::Listener, ctx: &DecodeContext) -> VResult<Listener> {
    let api = l
        .api_listener
        .and_then(|a| a.api_listener)
        .ok_or_else(|| ValidationError::new("listener has no api_listener"))?;
    let (type_name, bytes) = extension_type(&api).map_err(|e| e.at("api_listener"))?;
    let bytes = match bytes {
        Some(b) if type_name == HCM_TYPE => b,
        _ => bail!("api_listener: unsupported type {type_name:?}"),
    };
    let hcm: hcm_pb::HttpConnectionManager = decode_msg(bytes, "HttpConnectionManager")?;
    Ok(Listener {
        name: l.name,
        http_connection_manager: validate_hcm(hcm, ctx)
            .map_err(|e| e.at("HttpConnectionManager"))?,
    })
}

fn validate_hcm(
    hcm: hcm_pb::HttpConnectionManager,
    ctx: &DecodeContext,
) -> VResult<HttpConnectionManager> {
    use hcm_pb::http_connection_manager::RouteSpecifier;
    let route_config = match hcm.route_specifier {
        Some(RouteSpecifier::Rds(rds)) => {
            check_config_source(rds.config_source.as_ref()).map_err(|e| e.at("rds"))?;
            RouteSource::Rds(rds.route_config_name)
        }
        Some(RouteSpecifier::RouteConfig(rc)) => {
            RouteSource::Inline(route::validate(rc, ctx).map_err(|e| e.at("route_config"))?)
        }
        Some(RouteSpecifier::ScopedRoutes(_)) => bail!("scoped_routes are not supported"),
        None => bail!("no route_specifier"),
    };

    let max_stream_duration = match hcm
        .common_http_protocol_options
        .as_ref()
        .and_then(|o| o.max_stream_duration.as_ref())
    {
        Some(d) => Some(duration(d).map_err(|e| e.at("max_stream_duration"))?),
        None => None,
    };

    let http_filters = validate_filters(&hcm.http_filters, ctx)?;

    Ok(HttpConnectionManager {
        route_config,
        http_filters,
        max_stream_duration,
    })
}

fn validate_filters(
    filters: &[hcm_pb::HttpFilter],
    ctx: &super::DecodeContext,
) -> VResult<Vec<HttpFilter>> {
    use hcm_pb::http_filter::ConfigType;
    let mut names = HashSet::new();
    let mut out = Vec::new();
    for (i, f) in filters.iter().enumerate() {
        let at = |e: ValidationError| e.at(format!("http_filters[{i}] {:?}", f.name));
        if f.name.is_empty() {
            return Err(at(ValidationError::new("empty filter name")));
        }
        if !names.insert(f.name.as_str()) {
            return Err(at(ValidationError::new("duplicate filter name")));
        }
        let any = match &f.config_type {
            Some(ConfigType::TypedConfig(any)) => any,
            Some(ConfigType::ConfigDiscovery(_)) => {
                if f.is_optional {
                    continue;
                }
                return Err(at(ValidationError::new(
                    "config_discovery is not supported",
                )));
            }
            None => return Err(at(ValidationError::new("no typed_config"))),
        };
        let (type_name, bytes) = extension_type(any).map_err(at)?;
        let config =
            match super::filter::top_level(&type_name, bytes, &ctx.experiments).map_err(at)? {
                Some(c) => c,
                None if f.is_optional => continue,
                None => {
                    return Err(at(ValidationError::new(format!(
                        "unsupported filter type {type_name:?}"
                    ))));
                }
            };
        let last = i + 1 == filters.len();
        let terminal = config.is_terminal();
        if terminal && !last {
            return Err(at(ValidationError::new("terminal filter is not last")));
        }
        out.push(HttpFilter {
            name: f.name.clone(),
            config,
        });
    }
    match out.last() {
        Some(f) if f.config == HttpFilterConfig::Router => Ok(out),
        _ => bail!("http_filters: the last filter must be the router"),
    }
}

#[cfg(test)]
pub(crate) mod tests;
