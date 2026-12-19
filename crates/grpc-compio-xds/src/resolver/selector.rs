//! The xDS config selector: routes each call (gRFC A28) and turns the route
//! into the call's config: the cluster for `xds_cluster_manager`, the ring
//! hash, the timeout (A31), the retry policy (A44), and the HTTP filters
//! (fault injection, A33).

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use grpc_compio::client::service_config::{RetryPolicy, ServiceConfig};
use grpc_compio::client::{
    CallConfig, CallFilter, ClientCallFilter, ConfigSelector, FilterRequest, FilterStart,
};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Code, Status, rt};
use serde_json::json;

use crate::lb::ClusterSelection;
use crate::resource::filter::{
    FaultAbortKind, FaultConfig, FaultDelayKind, HttpFilterConfig, code_of_http_status,
};
use crate::resource::route::RetryPolicy as XdsRetryPolicy;
use crate::routing::{ClusterRef, RouteTable};

/// The config selector an [`XdsResolver`](super::XdsResolver) hands the
/// channel: the routes of the current configuration.
pub struct XdsConfigSelector {
    /// The routes.
    pub routes: RouteTable,
    channel_id: u64,
    /// Retry policies in the channel's form, by the route's policy.
    retries: RefCell<HashMap<*const XdsRetryPolicy, Option<RetryPolicy>>>,
    /// Calls with an active fault, per fault filter instance.
    active_faults: RefCell<HashMap<Rc<str>, Rc<Cell<u32>>>>,
}

impl std::fmt::Debug for XdsConfigSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XdsConfigSelector")
            .field("routes", &self.routes)
            .finish_non_exhaustive()
    }
}

impl XdsConfigSelector {
    pub(crate) fn new(routes: RouteTable, channel_id: u64) -> Self {
        XdsConfigSelector {
            routes,
            channel_id,
            retries: RefCell::new(HashMap::new()),
            active_faults: RefCell::new(HashMap::new()),
        }
    }

    /// The channel's form of an xDS retry policy; `None` when nothing is
    /// retried. At most 5 attempts, backoff doubling (gRFC A44).
    fn retry(&self, p: &XdsRetryPolicy) -> Option<RetryPolicy> {
        self.retries
            .borrow_mut()
            .entry(p as *const _)
            .or_insert_with(|| {
                let attempts = p.max_attempts.min(5);
                if attempts < 2 || p.retry_on.is_empty() {
                    return None;
                }
                let codes: Vec<&str> = p.retry_on.iter().map(|c| code_name(*c)).collect();
                let secs = |d: Duration| format!("{}.{:09}s", d.as_secs(), d.subsec_nanos());
                let sc = json!({"methodConfig": [{"name": [{}], "retryPolicy": {
                    "maxAttempts": attempts,
                    "initialBackoff": secs(p.initial_backoff),
                    "maxBackoff": secs(p.max_backoff),
                    "backoffMultiplier": 2,
                    "retryableStatusCodes": codes,
                }}]});
                let sc = ServiceConfig::from_json(&sc).ok()?;
                sc.select("/x/y", &MetadataMap::new()).ok()?.retry_policy
            })
            .clone()
    }
}

fn code_name(c: Code) -> &'static str {
    match c {
        Code::Cancelled => "CANCELLED",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::Internal => "INTERNAL",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        _ => "UNAVAILABLE",
    }
}

impl ConfigSelector for XdsConfigSelector {
    fn select(&self, method_path: &str, md: &MetadataMap) -> Result<CallConfig, Status> {
        let mut random = rt::random_u64;
        let route = self
            .routes
            .route(method_path, md, self.channel_id, &mut random)?;
        let mut config = CallConfig::default();
        config
            .extensions
            .insert(ClusterSelection(Arc::from(&*route.child)));
        config.request_hash = Some(route.hash);
        config.timeout = route.timeout;
        config.retry_policy = route.retry_policy.as_ref().and_then(|p| self.retry(p));
        if let Some(cluster) = route.cluster_ref {
            config.filters.push(Rc::new(HoldCluster(cluster)));
        }
        for (name, filter) in route.filters {
            if let HttpFilterConfig::Fault(fault) = filter {
                let active = self
                    .active_faults
                    .borrow_mut()
                    .entry(name)
                    .or_default()
                    .clone();
                config.filters.push(Rc::new(FaultFilter {
                    config: fault,
                    active,
                }));
            }
        }
        Ok(config)
    }
}

/// Keeps the call's cluster in the cluster manager while the call runs.
struct HoldCluster(ClusterRef);

impl ClientCallFilter for HoldCluster {
    fn new_call(&self, _method_path: &str) -> Box<dyn CallFilter> {
        Box::new(Held(self.0.clone()))
    }
}

struct Held(#[allow(dead_code)] ClusterRef);

impl CallFilter for Held {
    fn start(&mut self, _request: &mut FilterRequest<'_>) -> FilterStart {
        FilterStart::proceed()
    }
}

/// Fault injection (gRFC A33) from an HTTPFault filter.
struct FaultFilter {
    config: FaultConfig,
    active: Rc<Cell<u32>>,
}

impl ClientCallFilter for FaultFilter {
    fn new_call(&self, _method_path: &str) -> Box<dyn CallFilter> {
        Box::new(FaultCall {
            config: self.config.clone(),
            active: self.active.clone(),
            counted: false,
        })
    }
}

struct FaultCall {
    config: FaultConfig,
    active: Rc<Cell<u32>>,
    counted: bool,
}

fn header_u64(md: &MetadataMap, name: &str) -> Option<u64> {
    md.get(name)?.to_str().ok()?.trim().parse().ok()
}

/// Whether a fault with chance `per_million` (capped by the header's
/// percentage, when the header gives one) happens.
fn happens(per_million: u32, header_percent: Option<u64>) -> bool {
    let p = match header_percent {
        Some(h) => per_million.min((h.min(100) * 10_000) as u32),
        None => per_million,
    };
    rt::random_u64() % 1_000_000 < u64::from(p)
}

impl CallFilter for FaultCall {
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
        if let Some(max) = self.config.max_active_faults
            && self.active.get() >= max
        {
            return FilterStart::proceed();
        }
        let md = &*request.metadata;
        let delay = self.config.delay.as_ref().and_then(|d| {
            let (len, pct) = match d.delay {
                FaultDelayKind::Fixed(len) => (Some(len), None),
                FaultDelayKind::FromHeaders => (
                    header_u64(md, "x-envoy-fault-delay-request").map(Duration::from_millis),
                    header_u64(md, "x-envoy-fault-delay-request-percentage"),
                ),
            };
            let len = len?;
            happens(d.per_million, pct).then_some(len)
        });
        let abort = self.config.abort.as_ref().and_then(|a| {
            let (code, pct) = match a.status {
                FaultAbortKind::Status(c) => (Some(c), None),
                FaultAbortKind::FromHeaders => (
                    header_u64(md, "x-envoy-fault-abort-grpc-request")
                        .map(|c| Code::from_i32(c as i32))
                        .or_else(|| {
                            header_u64(md, "x-envoy-fault-abort-request")
                                .map(|h| code_of_http_status(h as u32))
                        }),
                    header_u64(md, "x-envoy-fault-abort-request-percentage"),
                ),
            };
            let code = code?;
            happens(a.per_million, pct).then_some(code)
        });
        if delay.is_none() && abort.is_none() {
            return FilterStart::proceed();
        }
        self.active.set(self.active.get() + 1);
        self.counted = true;
        let start = match abort {
            Some(code) => {
                FilterStart::fail(Status::new(code, "RPC terminated due to fault injection"))
            }
            None => FilterStart::proceed(),
        };
        match delay {
            Some(d) => start.after(d),
            None => start,
        }
    }
}

impl Drop for FaultCall {
    fn drop(&mut self) {
        if self.counted {
            self.active.set(self.active.get().saturating_sub(1));
        }
    }
}
