//! The xDS config selector: routes each call (gRFC A28) and turns the route
//! into the call's config: the cluster for `xds_cluster_manager`, the ring
//! hash, the timeout (A31), the retry policy (A44), and the HTTP filters
//! (fault injection, A33; stateful sessions, A55 and A60).

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::client::__internal::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
use grpc_compio::client::service_config::RetryPolicy;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Status, rt};
use grpc_compio_fault::{ActiveFault, FaultInjector};

use crate::lb::{AutoHostRewrite, ClusterSelection};
use crate::resource::composite::Chosen;
use crate::resource::filter::HttpFilterConfig;
use crate::resource::route::RetryPolicy as XdsRetryPolicy;
use crate::routing::{CLUSTER_PREFIX, ClusterRef, RouteTable};
use crate::session::SessionFilter;

/// The config selector an [`XdsResolver`](super::XdsResolver) hands the
/// channel: the routes of the current configuration.
pub struct XdsConfigSelector {
    /// The routes.
    pub(crate) routes: RouteTable,
    channel_id: u64,
    /// The fault injectors, per fault filter instance: calls with an active
    /// fault count against the instance's `max_active_faults`.
    faults: RefCell<HashMap<Rc<str>, FaultInjector>>,
    /// The GCP authentication filters' credentials (gRFC A83), shared with
    /// the resolver so they outlive this selector.
    #[cfg(feature = "gcp-authn")]
    gcp_authn: Rc<crate::gcp_authn::GcpAuthnState>,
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
            #[cfg(feature = "gcp-authn")]
            gcp_authn: Rc::default(),
        }
    }

    /// The GCP authentication filters take their credentials from `state`.
    #[cfg(feature = "gcp-authn")]
    pub(crate) fn gcp_authn(mut self, state: Rc<crate::gcp_authn::GcpAuthnState>) -> Self {
        self.gcp_authn = state;
        self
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
        for (name, filter) in &route.filters {
            self.add_filter(&mut config, name, name, filter, &route.child, path, md);
        }
        Ok(config)
    }
}

impl XdsConfigSelector {
    /// Adds the call filter of HTTP filter `instance` with `filter` to
    /// `config`, for a call to `path` with `md` routed to `child`. `name`
    /// keys the filter's state: `instance`, under its composite filters'
    /// names when nested.
    #[allow(clippy::too_many_arguments)]
    fn add_filter(
        &self,
        config: &mut CallConfig,
        name: &Rc<str>,
        instance: &str,
        filter: &HttpFilterConfig,
        child: &str,
        path: &str,
        md: &MetadataMap,
    ) {
        match filter {
            HttpFilterConfig::StatefulSession(Some(cookie)) => {
                if let Some(cluster) = child.strip_prefix(CLUSTER_PREFIX) {
                    config
                        .filters
                        .push(Rc::new(SessionFilter::new(cookie.clone(), cluster)));
                }
            }
            HttpFilterConfig::Fault(fault) => {
                let injector = self.fault(name.clone(), *fault);
                config.filters.push(Rc::new(FaultFilter(injector)));
            }
            // gRFC A103: the filters the matcher picks run here, in order.
            HttpFilterConfig::Composite(composite) => {
                let header = |header: &str| header_value(md, path, header);
                match composite.choose(&header, &mut rt::random_u64) {
                    Chosen::Skip => {}
                    Chosen::NoMatch => config.filters.push(Rc::new(Fail(Status::unavailable(
                        "the composite filter matched nothing",
                    )))),
                    Chosen::Run(filters) => {
                        for (nested, filter) in filters {
                            if matches!(filter, HttpFilterConfig::Rbac(_)) {
                                config.filters.push(Rc::new(Fail(Status::unavailable(format!(
                                    "the composite filter picked {nested:?}, which clients don't support"
                                )))));
                                return;
                            }
                            // Nested instances keep their own fault state.
                            let name: Rc<str> = Rc::from(format!("{name}/{nested}"));
                            self.add_filter(config, &name, nested, filter, child, path, md);
                        }
                    }
                }
            }
            #[cfg(feature = "gcp-authn")]
            HttpFilterConfig::GcpAuthn(gcp) => {
                self.add_gcp_authn(config, name, instance, gcp, child);
            }
            _ => {
                let _ = instance;
            }
        }
    }

    /// gRFC A83: the credentials for the audience the routed cluster's
    /// metadata gives under the filter's instance name. Nothing for a
    /// cluster specifier plugin's route or a cluster without that key; the
    /// call fails `UNAVAILABLE` when the cluster isn't known or the value
    /// isn't an audience.
    #[cfg(feature = "gcp-authn")]
    fn add_gcp_authn(
        &self,
        config: &mut CallConfig,
        name: &str,
        instance: &str,
        gcp: &crate::resource::filter::GcpAuthnConfig,
        child: &str,
    ) {
        use crate::resource::MetadataValue;
        let Some(cluster) = child.strip_prefix(CLUSTER_PREFIX) else {
            return;
        };
        let fail = |why: String| -> Rc<dyn RouteFilter> { Rc::new(Fail(Status::unavailable(why))) };
        let filter = match self.routes.config().clusters.get(cluster) {
            Some(Ok(cc)) => match cc.cluster.metadata.get(instance) {
                None => return,
                Some(MetadataValue::Audience(audience)) => {
                    let credentials = self.gcp_authn.credentials(name, gcp.cache_size(), audience);
                    Rc::new(crate::gcp_authn::GcpAuthnFilter(credentials))
                }
                Some(_) => fail(format!(
                    "cluster {cluster:?}: the metadata under {instance:?} is not an audience"
                )),
            },
            Some(Err(e)) => fail(format!("cluster {cluster:?} is not available: {e}")),
            None => fail(format!("cluster {cluster:?} is not available")),
        };
        config.filters.push(filter);
    }
}

/// A request header as the composite filter's matcher sees it: every value
/// joined by `,` (binary values in base64, as sent), or the path for
/// `:path`.
fn header_value(md: &MetadataMap, path: &str, name: &str) -> Option<String> {
    if name == ":path" {
        return Some(path.to_owned());
    }
    let headers: &http::HeaderMap = md.as_ref();
    let mut values = headers.get_all(name).iter();
    let mut joined = values.next()?.to_str().ok()?.to_owned();
    for value in values {
        joined.push(',');
        joined.push_str(value.to_str().ok()?);
    }
    Some(joined)
}

/// Fails every call (gRFC A103: a composite filter that can't run).
struct Fail(Status);

impl RouteFilter for Fail {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(Fail(self.0.clone()))
    }
}

impl RouteFilterCall for Fail {
    fn start(&mut self, _request: &mut FilterRequest<'_>) -> FilterStart {
        FilterStart::fail(self.0.clone())
    }
}

/// Keeps the call's cluster in the cluster manager while the call runs.
struct HoldCluster(ClusterRef);

impl RouteFilter for HoldCluster {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(Held {
            _cluster: self.0.clone(),
        })
    }
}

/// Holds the cluster reference until the call ends; never read.
struct Held {
    _cluster: ClusterRef,
}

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

#[cfg(test)]
mod tests;
