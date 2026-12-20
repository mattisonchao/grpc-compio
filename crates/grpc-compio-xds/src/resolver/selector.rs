//! The xDS config selector: routes each call (gRFC A28) and turns the route
//! into the call's config: the cluster for `xds_cluster_manager`, the ring
//! hash, the timeout (A31), the retry policy (A44), and the HTTP filters
//! (fault injection, A33; stateful sessions, A55 and A60).

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::client::service_config::RetryPolicy;
use grpc_compio::client::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Status, rt};
use grpc_compio_fault::{ActiveFault, FaultInjector};

use crate::lb::{AutoHostRewrite, ClusterSelection};
use crate::resource::filter::HttpFilterConfig;
use crate::resource::route::RetryPolicy as XdsRetryPolicy;
use crate::routing::{CLUSTER_PREFIX, ClusterRef, RouteTable};
use crate::session::SessionFilter;

/// The config selector an [`XdsResolver`](super::XdsResolver) hands the
/// channel: the routes of the current configuration.
pub struct XdsConfigSelector {
    /// The routes.
    pub routes: RouteTable,
    channel_id: u64,
    /// The fault injectors, per fault filter instance: calls with an active
    /// fault count against the instance's `max_active_faults`.
    faults: RefCell<HashMap<Rc<str>, FaultInjector>>,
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
            faults: RefCell::new(HashMap::new()),
        }
    }

    /// The injector of fault filter instance `name` with `config`: the
    /// instance's injector, or a new one when its config changed.
    fn fault(&self, name: Rc<str>, config: grpc_compio_fault::FaultConfig) -> FaultInjector {
        let mut faults = self.faults.borrow_mut();
        let injector = faults
            .entry(name)
            .or_insert_with(|| FaultInjector::new(config));
        if *injector.config() != config {
            *injector = FaultInjector::new(config);
        }
        injector.clone()
    }
}

/// The channel's form of an xDS retry policy; `None` when nothing is
/// retried. At most 5 attempts, backoff doubling (gRFC A44).
fn retry(p: &XdsRetryPolicy) -> Option<RetryPolicy> {
    RetryPolicy::new(
        p.max_attempts.min(5),
        p.initial_backoff,
        p.max_backoff,
        2.0,
        p.retry_on.iter().copied(),
    )
    .ok()
}

impl ConfigSelector for XdsConfigSelector {
    fn select(&self, path: &str, md: &MetadataMap) -> Result<CallConfig, Status> {
        let mut random = rt::random_u64;
        let route = self.routes.route(path, md, self.channel_id, &mut random)?;
        let mut config = CallConfig::default();
        config
            .extensions
            .insert(ClusterSelection(Arc::from(&*route.child)));
        if route.auto_host_rewrite {
            config.extensions.insert(AutoHostRewrite);
        }
        config.request_hash = Some(route.hash);
        config.timeout = route.timeout;
        config.retry_policy = route.retry_policy.as_ref().and_then(retry);
        if let Some(cluster) = route.cluster_ref {
            config.filters.push(Rc::new(HoldCluster(cluster)));
        } // coverage: unreachable (the route table makes a token for every child)
        for (name, filter) in route.filters {
            if let HttpFilterConfig::StatefulSession(Some(cookie)) = &filter
                && let Some(cluster) = route.child.strip_prefix(CLUSTER_PREFIX)
            {
                config
                    .filters
                    .push(Rc::new(SessionFilter::new(cookie.clone(), cluster)));
                continue;
            }
            if let HttpFilterConfig::Fault(fault) = filter {
                config
                    .filters
                    .push(Rc::new(FaultFilter(self.fault(name, fault))));
            }
        }
        Ok(config)
    }
}

/// Keeps the call's cluster in the cluster manager while the call runs.
struct HoldCluster(ClusterRef);

impl RouteFilter for HoldCluster {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(Held(self.0.clone()))
    }
}

struct Held(#[allow(dead_code)] ClusterRef);

impl RouteFilterCall for Held {
    fn start(&mut self, _request: &mut FilterRequest<'_>) -> FilterStart {
        FilterStart::proceed()
    }
}

/// Fault injection (gRFC A33) from an HTTPFault filter.
struct FaultFilter(FaultInjector);

impl RouteFilter for FaultFilter {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(FaultCall {
            injector: self.0.clone(),
            active: None,
        })
    }
}

struct FaultCall {
    injector: FaultInjector,
    /// The fault injected, active until the call ends.
    active: Option<ActiveFault>,
}

impl RouteFilterCall for FaultCall {
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
        let Some(active) = self.injector.start(request.metadata) else {
            return FilterStart::proceed();
        };
        let start = match &active.fault.abort {
            Some(status) => FilterStart::fail(status.clone()),
            None => FilterStart::proceed(),
        };
        let start = match active.fault.delay {
            Some(d) => start.after(d),
            None => start,
        };
        self.active = Some(active);
        start
    }
}
