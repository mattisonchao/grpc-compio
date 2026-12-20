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
pub(crate) mod tests {
    use super::*;
    use crate::pb::envoy::config::core::v3 as core_pb;
    use crate::pb::envoy::config::route::v3 as route_pb;
    use crate::resource::testutil::{any, dur};

    pub(crate) fn router() -> hcm_pb::HttpFilter {
        hcm_pb::HttpFilter {
            name: "router".into(),
            config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
                ROUTER_TYPE,
                &crate::pb::envoy::extensions::filters::http::router::v3::Router::default(),
            ))),
            ..Default::default()
        }
    }

    pub(crate) fn ads() -> core_pb::ConfigSource {
        core_pb::ConfigSource {
            config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Ads(
                Default::default(),
            )),
            ..Default::default()
        }
    }

    pub(crate) fn hcm_rds(route: &str) -> hcm_pb::HttpConnectionManager {
        hcm_pb::HttpConnectionManager {
            route_specifier: Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(
                hcm_pb::Rds {
                    config_source: Some(ads()),
                    route_config_name: route.into(),
                },
            )),
            http_filters: vec![router()],
            ..Default::default()
        }
    }

    pub(crate) fn listener_pb(
        name: &str,
        hcm: &hcm_pb::HttpConnectionManager,
    ) -> listener_pb::Listener {
        listener_pb::Listener {
            name: name.into(),
            api_listener: Some(listener_pb::ApiListener {
                api_listener: Some(any(HCM_TYPE, hcm)),
            }),
            ..Default::default()
        }
    }

    fn check(hcm: hcm_pb::HttpConnectionManager) -> VResult<Listener> {
        let bytes = prost::Message::encode_to_vec(&listener_pb("l", &hcm));
        let (name, r) = decode(&bytes, &DecodeContext::default()).unwrap();
        assert_eq!(name, "l");
        r
    }

    fn check_err(hcm: hcm_pb::HttpConnectionManager, want: &str) {
        let err = check(hcm).unwrap_err();
        assert!(err.message().contains(want), "got {err}, want {want:?}");
    }

    #[test]
    fn rds_listener() {
        let mut hcm = hcm_rds("route-a");
        hcm.common_http_protocol_options = Some(core_pb::HttpProtocolOptions {
            max_stream_duration: Some(dur(5, 0)),
            ..Default::default()
        });
        let l = check(hcm).unwrap();
        assert_eq!(l.name, "l");
        let h = &l.http_connection_manager;
        assert_eq!(h.route_config, RouteSource::Rds("route-a".into()));
        assert_eq!(h.max_stream_duration, Some(Duration::from_secs(5)));
        assert_eq!(
            h.http_filters,
            vec![HttpFilter {
                name: "router".into(),
                config: HttpFilterConfig::Router
            }]
        );
    }

    #[test]
    fn rds_from_self_config_source() {
        let mut hcm = hcm_rds("r");
        if let Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(rds)) =
            &mut hcm.route_specifier
        {
            rds.config_source = Some(core_pb::ConfigSource {
                config_source_specifier: Some(
                    core_pb::config_source::ConfigSourceSpecifier::Self_(Default::default()),
                ),
                ..Default::default()
            });
        }
        check(hcm).unwrap();
    }

    #[test]
    fn inline_route_config() {
        let mut hcm = hcm_rds("unused");
        hcm.route_specifier = Some(
            hcm_pb::http_connection_manager::RouteSpecifier::RouteConfig(
                route_pb::RouteConfiguration {
                    name: "inline".into(),
                    virtual_hosts: vec![route_pb::VirtualHost {
                        name: "vh".into(),
                        domains: vec!["*".into()],
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ),
        );
        let l = check(hcm).unwrap();
        match &l.http_connection_manager.route_config {
            RouteSource::Inline(rc) => {
                assert_eq!(rc.name, "inline");
                assert_eq!(rc.virtual_hosts.len(), 1);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn optional_unknown_filters_are_skipped() {
        let mut hcm = hcm_rds("r");
        hcm.http_filters.insert(
            0,
            hcm_pb::HttpFilter {
                name: "unknown".into(),
                is_optional: true,
                config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
                    "some.Unknown",
                    &core_pb::Locality::default(),
                ))),
                ..Default::default()
            },
        );
        let l = check(hcm).unwrap();
        assert_eq!(l.http_connection_manager.http_filters.len(), 1);
    }

    #[test]
    fn router_in_a_typed_struct() {
        let mut hcm = hcm_rds("r");
        hcm.http_filters = vec![hcm_pb::HttpFilter {
            name: "router".into(),
            config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
                "xds.type.v3.TypedStruct",
                &crate::pb::xds::r#type::v3::TypedStruct {
                    type_url: format!("type.googleapis.com/{ROUTER_TYPE}"),
                    value: None,
                },
            ))),
            ..Default::default()
        }];
        check(hcm).unwrap();
    }

    #[test]
    fn invalid_listeners() {
        // Not an API listener.
        let bytes = prost::Message::encode_to_vec(&listener_pb::Listener {
            name: "l".into(),
            ..Default::default()
        });
        let (_, r) = decode(&bytes, &DecodeContext::default()).unwrap();
        assert!(r.unwrap_err().message().contains("no api_listener"));

        // The api_listener is not an HCM.
        let bytes = prost::Message::encode_to_vec(&listener_pb::Listener {
            name: "l".into(),
            api_listener: Some(listener_pb::ApiListener {
                api_listener: Some(any("some.Other", &core_pb::Locality::default())),
            }),
            ..Default::default()
        });
        let (_, r) = decode(&bytes, &DecodeContext::default()).unwrap();
        assert!(r.unwrap_err().message().contains("unsupported type"));

        // Garbage bytes: not even a name.
        assert!(decode(&[0xff, 0xff], &DecodeContext::default()).is_err());

        let mut hcm = hcm_rds("r");
        hcm.route_specifier = None;
        check_err(hcm, "no route_specifier");

        let mut hcm = hcm_rds("r");
        hcm.route_specifier =
            Some(hcm_pb::http_connection_manager::RouteSpecifier::ScopedRoutes(Default::default()));
        check_err(hcm, "scoped_routes");

        let mut hcm = hcm_rds("r");
        if let Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(rds)) =
            &mut hcm.route_specifier
        {
            rds.config_source = None;
        }
        check_err(hcm, "ConfigSource is missing");

        let mut hcm = hcm_rds("r");
        if let Some(hcm_pb::http_connection_manager::RouteSpecifier::Rds(rds)) =
            &mut hcm.route_specifier
        {
            rds.config_source = Some(core_pb::ConfigSource {
                config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Path(
                    "/x".into(),
                )),
                ..Default::default()
            });
        }
        check_err(hcm, "neither ads nor self");

        let mut hcm = hcm_rds("r");
        hcm.common_http_protocol_options = Some(core_pb::HttpProtocolOptions {
            max_stream_duration: Some(dur(-1, 0)),
            ..Default::default()
        });
        check_err(hcm, "max_stream_duration");

        let mut hcm = hcm_rds("r");
        hcm.http_filters.clear();
        check_err(hcm, "must be the router");

        let mut hcm = hcm_rds("r");
        let mut dup = router();
        dup.name = "dup".into();
        dup.is_optional = true;
        dup.config_type = Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
            "some.Unknown",
            &core_pb::Locality::default(),
        )));
        hcm.http_filters.insert(0, dup.clone());
        hcm.http_filters.insert(0, dup);
        check_err(hcm, "duplicate filter name");

        let mut hcm = hcm_rds("r");
        let mut second = router();
        second.name = "router2".into();
        hcm.http_filters.push(second);
        check_err(hcm, "terminal filter is not last");

        let mut hcm = hcm_rds("r");
        hcm.http_filters.insert(
            0,
            hcm_pb::HttpFilter {
                name: "fault".into(),
                config_type: Some(hcm_pb::http_filter::ConfigType::TypedConfig(any(
                    "envoy.extensions.filters.http.rbac.v3.RBAC",
                    &core_pb::Locality::default(),
                ))),
                ..Default::default()
            },
        );
        check_err(hcm, "unsupported filter type");

        let mut hcm = hcm_rds("r");
        hcm.http_filters[0].config_type = None;
        check_err(hcm, "no typed_config");

        let mut hcm = hcm_rds("r");
        hcm.http_filters[0].name.clear();
        check_err(hcm, "empty filter name");
    }
}
