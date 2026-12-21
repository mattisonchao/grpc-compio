//! HTTP filter configs: what a listener's filter list and a route's
//! per-filter overrides ([gRFC A39]) may hold. The router ends every list;
//! fault injection ([gRFC A33]) also takes overrides per virtual host,
//! route and weighted cluster.
//!
//! [gRFC A33]: https://github.com/grpc/proposal/blob/master/A33-Fault-Injection.md
//! [gRFC A39]: https://github.com/grpc/proposal/blob/master/A39-xds-http-filters.md

use std::collections::BTreeMap;
use std::time::Duration;

use grpc_compio::Code;

use super::composite::{
    self, EXTENSION_WITH_MATCHER_PER_ROUTE_TYPE, EXTENSION_WITH_MATCHER_TYPE, Side,
};
use super::experiments::Experiments;
use super::{VResult, ValidationError, bail, decode_msg, duration, extension_type};
use crate::pb::envoy::extensions::filters::common::fault::v3 as common_fault_pb;
use crate::pb::envoy::extensions::filters::http::fault::v3 as fault_pb;

pub(crate) const ROUTER_TYPE: &str = "envoy.extensions.filters.http.router.v3.Router";
pub(crate) const FAULT_TYPE: &str = "envoy.extensions.filters.http.fault.v3.HTTPFault";
pub(crate) const SESSION_TYPE: &str =
    "envoy.extensions.filters.http.stateful_session.v3.StatefulSession";
const SESSION_ROUTE_TYPE: &str =
    "envoy.extensions.filters.http.stateful_session.v3.StatefulSessionPerRoute";
const COOKIE_STATE_TYPE: &str =
    "envoy.extensions.http.stateful_session.cookie.v3.CookieBasedSessionState";
const FILTER_CONFIG_TYPE: &str = "envoy.config.route.v3.FilterConfig";
#[cfg_attr(not(any(test, feature = "gcp-authn")), allow(dead_code))]
const GCP_AUTHN_TYPE: &str = "envoy.extensions.filters.http.gcp_authn.v3.GcpAuthnFilterConfig";
/// The token cache size when the config gives none (gRFC A83).
#[cfg_attr(not(any(test, feature = "gcp-authn")), allow(dead_code))]
const DEFAULT_GCP_AUTHN_CACHE_SIZE: u64 = 10;

/// The HTTP filters this client knows, with their config.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HttpFilterConfig {
    /// The terminal router filter.
    Router,
    /// Fault injection.
    Fault(FaultConfig),
    /// Stateful session affinity by cookie (gRFC A55); `None` does
    /// nothing.
    StatefulSession(Option<SessionCookie>),
    /// RBAC (gRFC A41): servers only; a server's filter list and route
    /// overrides carry it.
    Rbac(crate::server::rbac::RbacConfig),
    /// GCP authentication (gRFC A83): clients only; it sends each call an
    /// identity token for the audience in its cluster's metadata.
    GcpAuthn(GcpAuthnConfig),
    /// The composite filter (gRFC A103): picks per call which filters to
    /// run, by request headers. On clients and servers.
    Composite(CompositeConfig),
}

pub use super::composite::CompositeConfig;

/// A filter nested in a composite filter (gRFC A103), by its config's type,
/// at composite depth `depth`: the filters of `side` (all of them when the
/// side isn't known, as in a route's override). `name` is its instance
/// name.
pub(crate) fn nested(
    name: &str,
    type_name: &str,
    bytes: Option<&[u8]>,
    side: Side,
    depth: usize,
    experiments: &Experiments,
) -> VResult<HttpFilterConfig> {
    use crate::server::rbac::{RBAC_TYPE, validate_filter};
    Ok(match type_name {
        ROUTER_TYPE => HttpFilterConfig::Router,
        FAULT_TYPE if side != Side::Server => HttpFilterConfig::Fault(fault(bytes)?),
        SESSION_TYPE if side != Side::Server => HttpFilterConfig::StatefulSession(session(bytes)?),
        RBAC_TYPE if side != Side::Client => {
            let Some(bytes) = bytes else {
                bail!("RBAC in a TypedStruct is not supported");
            };
            HttpFilterConfig::Rbac(validate_filter(bytes, name, experiments)?)
        }
        EXTENSION_WITH_MATCHER_TYPE => HttpFilterConfig::Composite(composite::top_level(
            bytes,
            side,
            depth,
            experiments,
            &nested,
        )?),
        #[cfg(feature = "gcp-authn")]
        GCP_AUTHN_TYPE if side != Side::Server => HttpFilterConfig::GcpAuthn(gcp_authn(bytes)?),
        #[cfg(feature = "gcp-authn")]
        GCP_AUTHN_TYPE => bail!("{type_name} is not supported on servers"),
        FAULT_TYPE | SESSION_TYPE => bail!("{type_name} is not supported on servers"),
        RBAC_TYPE => bail!("{type_name} is not supported on clients"),
        _ => bail!("unsupported filter type {type_name:?}"),
    })
}

/// The config of the GCP authentication filter (gRFC A83).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GcpAuthnConfig {
    cache_size: u64,
}

impl GcpAuthnConfig {
    /// The most audiences whose credentials the filter keeps
    /// (`cache_config.cache_size`); 10 unless the config says otherwise.
    pub fn cache_size(&self) -> u64 {
        self.cache_size
    }
}

/// The GCP authentication filter's config (gRFC A83): only the cache size
/// is read, as in C++. It takes no per-route overrides. Without the
/// `gcp-authn` feature the filter type is unsupported.
#[cfg_attr(not(any(test, feature = "gcp-authn")), allow(dead_code))]
fn gcp_authn(bytes: Option<&[u8]>) -> VResult<GcpAuthnConfig> {
    use crate::pb::envoy::extensions::filters::http::gcp_authn::v3::GcpAuthnFilterConfig;
    let Some(bytes) = bytes else {
        bail!("GcpAuthnFilterConfig in a TypedStruct is not supported");
    };
    let config: GcpAuthnFilterConfig = decode_msg(bytes, "GcpAuthnFilterConfig")?;
    let cache_size = config
        .cache_config
        .and_then(|c| c.cache_size)
        .unwrap_or(DEFAULT_GCP_AUTHN_CACHE_SIZE);
    if cache_size == 0 {
        bail!("cache_config.cache_size: must be greater than 0");
    }
    Ok(GcpAuthnConfig { cache_size })
}

impl HttpFilterConfig {
    /// Whether the filter ends the list.
    pub fn is_terminal(&self) -> bool {
        matches!(self, HttpFilterConfig::Router)
    }
}

/// Fault injection ([gRFC A33]): delays and aborts for a share of calls.
/// The config is `grpc-compio-fault`'s, which also decides each call's
/// fault; xDS converts the `HTTPFault` proto into it.
///
/// [gRFC A33]: https://github.com/grpc/proposal/blob/master/A33-Fault-Injection.md
pub use grpc_compio_fault::FaultConfig;

/// A per-route override of a filter.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FilterOverride {
    /// Use this config for the filter.
    Config(HttpFilterConfig),
    /// The filter does nothing on this route.
    Disabled,
}

/// Overrides by filter instance name.
pub type FilterOverrides = BTreeMap<String, FilterOverride>;

/// The gRPC status of an HTTP status, as the gRPC HTTP mapping says.
pub fn code_of_http_status(status: u32) -> Code {
    match status {
        400 => Code::Internal,
        401 => Code::Unauthenticated,
        403 => Code::PermissionDenied,
        404 => Code::Unimplemented,
        429 | 502 | 503 | 504 => Code::Unavailable,
        _ => Code::Unknown,
    }
}

/// A listener's filter, by its config's type; `None` for types this
/// client doesn't know.
pub(crate) fn top_level(
    type_name: &str,
    bytes: Option<&[u8]>,
    experiments: &Experiments,
) -> VResult<Option<HttpFilterConfig>> {
    Ok(match type_name {
        ROUTER_TYPE => Some(HttpFilterConfig::Router),
        FAULT_TYPE => Some(HttpFilterConfig::Fault(fault(bytes)?)),
        SESSION_TYPE => Some(HttpFilterConfig::StatefulSession(session(bytes)?)),
        EXTENSION_WITH_MATCHER_TYPE if experiments.composite_filter => {
            Some(HttpFilterConfig::Composite(composite::top_level(
                bytes,
                Side::Client,
                1,
                experiments,
                &nested,
            )?))
        }
        #[cfg(feature = "gcp-authn")]
        GCP_AUTHN_TYPE => Some(HttpFilterConfig::GcpAuthn(gcp_authn(bytes)?)),
        _ => None,
    })
}

/// A proto percentage as the fault crate's, keeping its denominator.
fn percentage(
    p: &Option<crate::pb::envoy::r#type::v3::FractionalPercent>,
) -> VResult<grpc_compio_fault::FractionalPercent> {
    use crate::pb::envoy::r#type::v3::fractional_percent::DenominatorType as D;
    use grpc_compio_fault::{Denominator, FractionalPercent};
    let Some(p) = p else {
        // No percentage: no call.
        return Ok(FractionalPercent::new(0, Denominator::Hundred));
    };
    let denominator = match D::try_from(p.denominator) {
        Ok(D::Hundred) => Denominator::Hundred,
        Ok(D::TenThousand) => Denominator::TenThousand,
        Ok(D::Million) => Denominator::Million,
        Err(_) => bail!("unknown denominator {}", p.denominator),
    };
    Ok(FractionalPercent::new(p.numerator, denominator))
}

fn fault(bytes: Option<&[u8]>) -> VResult<FaultConfig> {
    use grpc_compio_fault::{AbortSource, DelaySource, FaultAbort, FaultDelay};
    let Some(bytes) = bytes else {
        bail!("HTTPFault in a TypedStruct is not supported");
    };
    let f: fault_pb::HttpFault = decode_msg(bytes, "HTTPFault")?;
    let delay = match &f.delay {
        None => None,
        Some(d) => {
            use common_fault_pb::fault_delay::FaultDelaySecifier as S;
            let source = match &d.fault_delay_secifier {
                Some(S::FixedDelay(fd)) => {
                    DelaySource::Fixed(duration(fd).map_err(|e| e.at("fixed_delay"))?)
                }
                Some(S::HeaderDelay(_)) => DelaySource::Header,
                None => bail!("delay has no fixed_delay or header_delay"),
            };
            Some(FaultDelay::new(
                source,
                percentage(&d.percentage).map_err(|e| e.at("delay.percentage"))?,
            ))
        }
    };
    let abort = match &f.abort {
        None => None,
        Some(a) => {
            use fault_pb::fault_abort::ErrorType as E;
            let source = match a.error_type {
                Some(E::GrpcStatus(c)) => {
                    let c = i32::try_from(c)
                        .ok()
                        .filter(|c| (0..=16).contains(c))
                        .ok_or_else(|| {
                            ValidationError::new(format!(
                                "abort.grpc_status {c} is not a gRPC code"
                            ))
                        })?;
                    AbortSource::Grpc(Code::from_i32(c))
                }
                Some(E::HttpStatus(h)) => {
                    if !(200..600).contains(&h) {
                        bail!("abort.http_status {h} out of range");
                    }
                    AbortSource::Http(h as u16)
                }
                Some(E::HeaderAbort(_)) => AbortSource::Header,
                None => bail!("abort has no error_type"),
            };
            Some(FaultAbort::new(
                source,
                percentage(&a.percentage).map_err(|e| e.at("abort.percentage"))?,
            ))
        }
    };
    Ok(FaultConfig::new()
        .delay(delay)
        .abort(abort)
        .max_active_faults(f.max_active_faults))
}

/// The session cookie of a stateful session filter.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SessionCookie {
    /// The cookie's name.
    pub name: String,
    /// The path it is set for.
    pub path: String,
    /// Its lifetime; a session cookie when `None`.
    pub ttl: Option<Duration>,
}

fn session_msg(
    s: &crate::pb::envoy::extensions::filters::http::stateful_session::v3::StatefulSession,
) -> VResult<Option<SessionCookie>> {
    let Some(state) = &s.session_state else {
        return Ok(None);
    };
    let any = state
        .typed_config
        .as_ref()
        .ok_or_else(|| ValidationError::new("session_state has no typed_config"))?;
    let (tn, bytes) = extension_type(any)?;
    let Some(bytes) = bytes.filter(|_| tn == COOKIE_STATE_TYPE) else {
        bail!("unsupported session state {tn:?}");
    };
    let c: crate::pb::envoy::extensions::http::stateful_session::cookie::v3::CookieBasedSessionState =
        decode_msg(bytes, "CookieBasedSessionState")?;
    let cookie = c
        .cookie
        .ok_or_else(|| ValidationError::new("CookieBasedSessionState has no cookie"))?;
    if cookie.name.is_empty() {
        bail!("the session cookie has no name");
    }
    let ttl = cookie
        .ttl
        .as_ref()
        .map(duration)
        .transpose()
        .map_err(|e| e.at("cookie.ttl"))?;
    Ok(Some(SessionCookie {
        name: cookie.name,
        path: cookie.path,
        ttl,
    }))
}

fn session(bytes: Option<&[u8]>) -> VResult<Option<SessionCookie>> {
    let Some(bytes) = bytes else {
        bail!("StatefulSession in a TypedStruct is not supported");
    };
    session_msg(&decode_msg(bytes, "StatefulSession")?)
}

fn session_override(bytes: Option<&[u8]>) -> VResult<FilterOverride> {
    use crate::pb::envoy::extensions::filters::http::stateful_session::v3::stateful_session_per_route::Override;
    use crate::pb::envoy::extensions::filters::http::stateful_session::v3::StatefulSessionPerRoute;
    let Some(bytes) = bytes else {
        bail!("StatefulSessionPerRoute in a TypedStruct is not supported");
    };
    let r: StatefulSessionPerRoute = decode_msg(bytes, "StatefulSessionPerRoute")?;
    Ok(match r.r#override {
        Some(Override::Disabled(true)) => FilterOverride::Disabled,
        Some(Override::StatefulSession(s)) => {
            FilterOverride::Config(HttpFilterConfig::StatefulSession(session_msg(&s)?))
        }
        _ => bail!("StatefulSessionPerRoute has no override"),
    })
}

/// The per-filter overrides of a virtual host, route or weighted cluster.
/// Overrides of filters this client doesn't know (or that take none) are
/// errors unless marked optional.
pub(crate) fn overrides(
    map: &std::collections::HashMap<String, prost_types::Any>,
    experiments: &Experiments,
) -> VResult<FilterOverrides> {
    let mut out = FilterOverrides::new();
    for (name, any) in map {
        let at = |e: ValidationError| e.at(format!("typed_per_filter_config {name:?}"));
        let (any, optional) = if super::type_name(&any.type_url) == FILTER_CONFIG_TYPE {
            let fc: crate::pb::envoy::config::route::v3::FilterConfig =
                decode_msg(&any.value, "FilterConfig").map_err(at)?;
            if fc.disabled {
                out.insert(name.clone(), FilterOverride::Disabled);
                continue;
            }
            match fc.config {
                Some(c) => (c, fc.is_optional),
                None if fc.is_optional => continue,
                None => return Err(at(ValidationError::new("FilterConfig has no config"))),
            }
        } else {
            (any.clone(), false)
        };
        let (tn, bytes) = extension_type(&any).map_err(at)?;
        let config = match tn.as_str() {
            FAULT_TYPE => Some(FilterOverride::Config(HttpFilterConfig::Fault(
                fault(bytes).map_err(at)?,
            ))),
            SESSION_ROUTE_TYPE => Some(session_override(bytes).map_err(at)?),
            EXTENSION_WITH_MATCHER_PER_ROUTE_TYPE if experiments.composite_filter => {
                Some(FilterOverride::Config(HttpFilterConfig::Composite(
                    composite::per_route(bytes, experiments, &nested).map_err(at)?,
                )))
            }
            crate::server::rbac::RBAC_PER_ROUTE_TYPE => {
                let Some(bytes) = bytes else {
                    return Err(at(ValidationError::new(
                        "RBACPerRoute in a TypedStruct is not supported",
                    )));
                };
                Some(FilterOverride::Config(HttpFilterConfig::Rbac(
                    crate::server::rbac::validate_per_route(bytes, name, experiments)
                        .map_err(at)?,
                )))
            }
            _ => None,
        };
        match config {
            Some(c) => {
                out.insert(name.clone(), c);
            }
            None if optional => {}
            None => {
                return Err(at(ValidationError::new(format!(
                    "unsupported override {tn:?}"
                ))));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod session_tests;
