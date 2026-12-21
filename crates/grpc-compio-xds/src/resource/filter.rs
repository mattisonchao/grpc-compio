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
pub(crate) mod tests {
    use super::*;
    use crate::pb::envoy::r#type::v3::FractionalPercent;
    use crate::resource::testutil::{any, dur};

    pub(crate) fn fault_any(f: &fault_pb::HttpFault) -> prost_types::Any {
        any(FAULT_TYPE, f)
    }

    fn pct(n: u32) -> Option<FractionalPercent> {
        Some(FractionalPercent {
            numerator: n,
            denominator: 0,
        })
    }

    /// Filters nested in a composite filter, by side: a stateful session
    /// and the GCP authentication filter run on clients only, and RBAC must
    /// come as its own message.
    #[test]
    fn nested_filters_by_side() {
        let x = Experiments::all();
        let parse = |type_name: &str, bytes: Option<&[u8]>, side: Side| {
            nested("n", type_name, bytes, side, 1, &x)
        };
        assert_eq!(
            parse(SESSION_TYPE, Some(&[]), Side::Client).unwrap(),
            HttpFilterConfig::StatefulSession(None)
        );
        let rbac = crate::server::rbac::RBAC_TYPE;
        assert!(
            parse(rbac, None, Side::Server)
                .unwrap_err()
                .message()
                .contains("TypedStruct"),
        );
        #[cfg(feature = "gcp-authn")]
        {
            assert!(matches!(
                parse(GCP_AUTHN_TYPE, Some(&[]), Side::Either).unwrap(),
                HttpFilterConfig::GcpAuthn(c) if c.cache_size() == 10
            ));
            assert!(
                parse(GCP_AUTHN_TYPE, Some(&[]), Side::Server)
                    .unwrap_err()
                    .message()
                    .contains("not supported on servers"),
            );
        }
    }

    /// gRFC A83: the cache size defaults to 10 and must not be 0.
    #[test]
    fn gcp_authn_configs() {
        use crate::pb::envoy::extensions::filters::http::gcp_authn::v3 as gcp_pb;
        let config = |size: Option<u64>| {
            let config = gcp_pb::GcpAuthnFilterConfig {
                cache_config: size.map(|value| gcp_pb::TokenCacheConfig {
                    cache_size: Some(value),
                }),
                ..Default::default()
            };
            let any = any(GCP_AUTHN_TYPE, &config);
            gcp_authn(Some(&any.value))
        };
        assert_eq!(config(None).unwrap().cache_size(), 10);
        assert_eq!(config(Some(3)).unwrap().cache_size(), 3);
        let error = config(Some(0)).unwrap_err().to_string();
        assert!(error.contains("must be greater than 0"), "{error}");
        let error = gcp_authn(None).unwrap_err().to_string();
        assert!(error.contains("TypedStruct"), "{error}");
        let error = gcp_authn(Some(&[0xff])).unwrap_err().to_string();
        assert!(
            error.contains("cannot decode GcpAuthnFilterConfig"),
            "{error}"
        );
    }

    pub(crate) fn abort_all(code: u32) -> fault_pb::HttpFault {
        fault_pb::HttpFault {
            abort: Some(fault_pb::FaultAbort {
                percentage: pct(100),
                error_type: Some(fault_pb::fault_abort::ErrorType::GrpcStatus(code)),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn faults() {
        let f = fault_pb::HttpFault {
            delay: Some(common_fault_pb::FaultDelay {
                percentage: pct(50),
                fault_delay_secifier: Some(
                    common_fault_pb::fault_delay::FaultDelaySecifier::FixedDelay(dur(2, 0)),
                ),
            }),
            abort: Some(fault_pb::FaultAbort {
                percentage: None,
                error_type: Some(fault_pb::fault_abort::ErrorType::HttpStatus(503)),
                ..Default::default()
            }),
            max_active_faults: Some(3),
            ..Default::default()
        };
        let c = fault(Some(&prost::Message::encode_to_vec(&f))).unwrap();
        use grpc_compio_fault::{
            AbortSource, DelaySource, Denominator, FaultAbort, FaultDelay,
            FractionalPercent as Share,
        };
        assert_eq!(
            c.delay,
            Some(FaultDelay::new(
                DelaySource::Fixed(Duration::from_secs(2)),
                Share::from_percent(50),
            ))
        );
        // An HTTP status is kept; the fault crate maps it when it aborts.
        assert_eq!(
            c.abort,
            Some(FaultAbort::new(
                AbortSource::Http(503),
                Share::new(0, Denominator::Hundred),
            ))
        );
        assert_eq!(c.max_active_faults, Some(3));

        let c = fault(Some(&prost::Message::encode_to_vec(&abort_all(14)))).unwrap();
        assert_eq!(
            c.abort.unwrap().source,
            AbortSource::Grpc(Code::Unavailable)
        );

        let headers = fault_pb::HttpFault {
            delay: Some(common_fault_pb::FaultDelay {
                percentage: pct(100),
                fault_delay_secifier: Some(
                    common_fault_pb::fault_delay::FaultDelaySecifier::HeaderDelay(
                        Default::default(),
                    ),
                ),
            }),
            abort: Some(fault_pb::FaultAbort {
                percentage: pct(100),
                error_type: Some(fault_pb::fault_abort::ErrorType::HeaderAbort(
                    Default::default(),
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let c = fault(Some(&prost::Message::encode_to_vec(&headers))).unwrap();
        assert_eq!(c.delay.unwrap().source, DelaySource::Header);
        assert_eq!(c.abort.unwrap().source, AbortSource::Header);

        // Denominators are kept, not rounded.
        let mut fine = abort_all(14);
        fine.abort.as_mut().unwrap().percentage = Some(FractionalPercent {
            numerator: 7,
            denominator: 2,
        });
        let c = fault(Some(&prost::Message::encode_to_vec(&fine))).unwrap();
        assert_eq!(
            c.abort.unwrap().percentage,
            Share::new(7, Denominator::Million)
        );

        assert!(fault(Some(&prost::Message::encode_to_vec(&abort_all(17)))).is_err());
        let bad_http = fault_pb::HttpFault {
            abort: Some(fault_pb::FaultAbort {
                error_type: Some(fault_pb::fault_abort::ErrorType::HttpStatus(99)),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(fault(Some(&prost::Message::encode_to_vec(&bad_http))).is_err());
        let no_delay = fault_pb::HttpFault {
            delay: Some(common_fault_pb::FaultDelay::default()),
            ..Default::default()
        };
        assert!(fault(Some(&prost::Message::encode_to_vec(&no_delay))).is_err());
        assert!(fault(None).is_err());
    }

    #[test]
    fn http_status_mapping() {
        assert_eq!(code_of_http_status(400), Code::Internal);
        assert_eq!(code_of_http_status(401), Code::Unauthenticated);
        assert_eq!(code_of_http_status(403), Code::PermissionDenied);
        assert_eq!(code_of_http_status(404), Code::Unimplemented);
        for s in [429, 502, 503, 504] {
            assert_eq!(code_of_http_status(s), Code::Unavailable);
        }
        assert_eq!(code_of_http_status(500), Code::Unknown);
    }

    #[test]
    fn override_maps() {
        use crate::pb::envoy::config::route::v3::FilterConfig;
        let mut m = std::collections::HashMap::new();
        m.insert("fault".to_owned(), fault_any(&abort_all(3)));
        m.insert(
            "off".to_owned(),
            any(
                FILTER_CONFIG_TYPE,
                &FilterConfig {
                    config: None,
                    is_optional: false,
                    disabled: true,
                },
            ),
        );
        m.insert(
            "opt".to_owned(),
            any(
                FILTER_CONFIG_TYPE,
                &FilterConfig {
                    config: Some(any("some.Unknown", &fault_pb::HttpFault::default())),
                    is_optional: true,
                    disabled: false,
                },
            ),
        );
        let o = overrides(&m, &Default::default()).unwrap();
        assert_eq!(o.len(), 2);
        assert!(matches!(
            o["fault"],
            FilterOverride::Config(HttpFilterConfig::Fault(_))
        ));
        assert_eq!(o["off"], FilterOverride::Disabled);

        let mut m = std::collections::HashMap::new();
        m.insert(
            "x".to_owned(),
            any("some.Unknown", &fault_pb::HttpFault::default()),
        );
        assert!(
            overrides(&m, &Default::default())
                .unwrap_err()
                .message()
                .contains("unsupported override")
        );
    }
}

#[cfg(test)]
mod session_tests {
    use super::*;
    use crate::pb::envoy::config::core::v3::TypedExtensionConfig;
    use crate::pb::envoy::extensions::filters::http::stateful_session::v3 as ss_pb;
    use crate::pb::envoy::extensions::http::stateful_session::cookie::v3 as cookie_pb;
    use crate::resource::testutil::{any, dur};

    fn with_cookie(name: &str) -> ss_pb::StatefulSession {
        ss_pb::StatefulSession {
            session_state: Some(TypedExtensionConfig {
                name: "cookie".into(),
                typed_config: Some(any(
                    COOKIE_STATE_TYPE,
                    &cookie_pb::CookieBasedSessionState {
                        cookie: Some(crate::pb::envoy::r#type::http::v3::Cookie {
                            name: name.into(),
                            ttl: Some(dur(60, 0)),
                            path: "/".into(),
                            attributes: vec![],
                        }),
                    },
                )),
            }),
            ..Default::default()
        }
    }

    fn enc<M: prost::Message>(m: &M) -> Vec<u8> {
        m.encode_to_vec()
    }

    #[test]
    fn session_filter() {
        let c = session(Some(&enc(&with_cookie("grpc-session"))))
            .unwrap()
            .unwrap();
        assert_eq!(c.name, "grpc-session");
        assert_eq!(c.path, "/");
        assert_eq!(c.ttl, Some(Duration::from_secs(60)));
        assert_eq!(
            top_level(
                SESSION_TYPE,
                Some(&enc(&with_cookie("x"))),
                &Default::default()
            )
            .unwrap()
            .map(|c| matches!(c, HttpFilterConfig::StatefulSession(Some(_)))),
            Some(true)
        );
        // No session state: the filter does nothing.
        assert_eq!(
            session(Some(&enc(&ss_pb::StatefulSession::default()))).unwrap(),
            None
        );
        assert!(
            session(Some(&enc(&with_cookie(""))))
                .unwrap_err()
                .message()
                .contains("no name")
        );
    }

    #[test]
    fn session_overrides() {
        let mut m = std::collections::HashMap::new();
        m.insert(
            "off".to_owned(),
            any(
                SESSION_ROUTE_TYPE,
                &ss_pb::StatefulSessionPerRoute {
                    r#override: Some(ss_pb::stateful_session_per_route::Override::Disabled(true)),
                },
            ),
        );
        m.insert(
            "other".to_owned(),
            any(
                SESSION_ROUTE_TYPE,
                &ss_pb::StatefulSessionPerRoute {
                    r#override: Some(
                        ss_pb::stateful_session_per_route::Override::StatefulSession(with_cookie(
                            "route-cookie",
                        )),
                    ),
                },
            ),
        );
        let o = overrides(&m, &Default::default()).unwrap();
        assert_eq!(o["off"], FilterOverride::Disabled);
        match &o["other"] {
            FilterOverride::Config(HttpFilterConfig::StatefulSession(Some(c))) => {
                assert_eq!(c.name, "route-cookie")
            }
            other => panic!("{other:?}"),
        }
    }
}
