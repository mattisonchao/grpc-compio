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

use super::{VResult, ValidationError, bail, decode_msg, duration, extension_type, per_million};
use crate::pb::envoy::extensions::filters::common::fault::v3 as common_fault_pb;
use crate::pb::envoy::extensions::filters::http::fault::v3 as fault_pb;

pub(crate) const ROUTER_TYPE: &str = "envoy.extensions.filters.http.router.v3.Router";
pub(crate) const FAULT_TYPE: &str = "envoy.extensions.filters.http.fault.v3.HTTPFault";
const FILTER_CONFIG_TYPE: &str = "envoy.config.route.v3.FilterConfig";

/// The HTTP filters this client knows, with their config.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HttpFilterConfig {
    /// The terminal router filter.
    Router,
    /// Fault injection.
    Fault(FaultConfig),
}

impl HttpFilterConfig {
    /// Whether the filter ends the list.
    pub fn is_terminal(&self) -> bool {
        matches!(self, HttpFilterConfig::Router)
    }
}

/// Fault injection ([gRFC A33]): delays and aborts for a share of calls.
///
/// [gRFC A33]: https://github.com/grpc/proposal/blob/master/A33-Fault-Injection.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FaultConfig {
    /// Delay calls before they start.
    pub delay: Option<FaultDelay>,
    /// Fail calls.
    pub abort: Option<FaultAbort>,
    /// The most calls with an active fault at once; unlimited when `None`.
    pub max_active_faults: Option<u32>,
}

/// A delay fault.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FaultDelay {
    /// How long.
    pub delay: FaultDelayKind,
    /// The share of calls delayed, in parts per million.
    pub per_million: u32,
}

/// Where a delay comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FaultDelayKind {
    /// A fixed delay.
    Fixed(Duration),
    /// The `x-envoy-fault-delay-request` header (milliseconds), with the
    /// share from `x-envoy-fault-delay-request-percentage`.
    FromHeaders,
}

/// An abort fault.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FaultAbort {
    /// The status calls fail with.
    pub status: FaultAbortKind,
    /// The share of calls failed, in parts per million.
    pub per_million: u32,
}

/// Where an abort's status comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FaultAbortKind {
    /// This gRPC status (an HTTP status is mapped to one).
    Status(Code),
    /// The `x-envoy-fault-abort-grpc-request` or
    /// `x-envoy-fault-abort-request` header, with the share from
    /// `x-envoy-fault-abort-request-percentage`.
    FromHeaders,
}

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
) -> VResult<Option<HttpFilterConfig>> {
    Ok(match type_name {
        ROUTER_TYPE => Some(HttpFilterConfig::Router),
        FAULT_TYPE => Some(HttpFilterConfig::Fault(fault(bytes)?)),
        _ => None,
    })
}

fn fault(bytes: Option<&[u8]>) -> VResult<FaultConfig> {
    let Some(bytes) = bytes else {
        bail!("HTTPFault in a TypedStruct is not supported");
    };
    let f: fault_pb::HttpFault = decode_msg(bytes, "HTTPFault")?;
    let pct = |p: &Option<crate::pb::envoy::r#type::v3::FractionalPercent>| -> VResult<u32> {
        p.as_ref()
            .map(per_million)
            .transpose()
            .map(|v| v.unwrap_or(0))
    };
    let delay = match &f.delay {
        None => None,
        Some(d) => {
            use common_fault_pb::fault_delay::FaultDelaySecifier as S;
            let delay = match &d.fault_delay_secifier {
                Some(S::FixedDelay(fd)) => {
                    FaultDelayKind::Fixed(duration(fd).map_err(|e| e.at("fixed_delay"))?)
                }
                Some(S::HeaderDelay(_)) => FaultDelayKind::FromHeaders,
                None => bail!("delay has no fixed_delay or header_delay"),
            };
            Some(FaultDelay {
                delay,
                per_million: pct(&d.percentage).map_err(|e| e.at("delay.percentage"))?,
            })
        }
    };
    let abort = match &f.abort {
        None => None,
        Some(a) => {
            use fault_pb::fault_abort::ErrorType as E;
            let status = match a.error_type {
                Some(E::GrpcStatus(c)) => {
                    let c = i32::try_from(c)
                        .ok()
                        .filter(|c| (0..=16).contains(c))
                        .ok_or_else(|| {
                            ValidationError::new(format!(
                                "abort.grpc_status {c} is not a gRPC code"
                            ))
                        })?;
                    FaultAbortKind::Status(Code::from_i32(c))
                }
                Some(E::HttpStatus(h)) => {
                    if !(200..600).contains(&h) {
                        bail!("abort.http_status {h} out of range");
                    }
                    FaultAbortKind::Status(code_of_http_status(h))
                }
                Some(E::HeaderAbort(_)) => FaultAbortKind::FromHeaders,
                None => bail!("abort has no error_type"),
            };
            Some(FaultAbort {
                status,
                per_million: pct(&a.percentage).map_err(|e| e.at("abort.percentage"))?,
            })
        }
    };
    Ok(FaultConfig {
        delay,
        abort,
        max_active_faults: f.max_active_faults,
    })
}

/// The per-filter overrides of a virtual host, route or weighted cluster.
/// Overrides of filters this client doesn't know (or that take none) are
/// errors unless marked optional.
pub(crate) fn overrides(
    map: &std::collections::HashMap<String, prost_types::Any>,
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
            FAULT_TYPE => Some(HttpFilterConfig::Fault(fault(bytes).map_err(at)?)),
            _ => None,
        };
        match config {
            Some(c) => {
                out.insert(name.clone(), FilterOverride::Config(c));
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
        assert_eq!(
            c.delay,
            Some(FaultDelay {
                delay: FaultDelayKind::Fixed(Duration::from_secs(2)),
                per_million: 500_000
            })
        );
        assert_eq!(
            c.abort,
            Some(FaultAbort {
                status: FaultAbortKind::Status(Code::Unavailable),
                per_million: 0
            })
        );
        assert_eq!(c.max_active_faults, Some(3));

        let c = fault(Some(&prost::Message::encode_to_vec(&abort_all(14)))).unwrap();
        assert_eq!(
            c.abort.unwrap().status,
            FaultAbortKind::Status(Code::Unavailable)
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
        assert_eq!(c.delay.unwrap().delay, FaultDelayKind::FromHeaders);
        assert_eq!(c.abort.unwrap().status, FaultAbortKind::FromHeaders);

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
        let o = overrides(&m).unwrap();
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
            overrides(&m)
                .unwrap_err()
                .message()
                .contains("unsupported override")
        );
    }
}
