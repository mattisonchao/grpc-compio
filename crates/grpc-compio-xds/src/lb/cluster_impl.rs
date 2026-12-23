//! `xds_cluster_impl_experimental` (gRFCs A27, A28): what one cluster adds
//! around its endpoint policy: drop overloads, the cluster's limit on
//! concurrent requests (circuit breaking), and the counts load reporting
//! (LRS) sends; and, for routes that ask for it, each call's `:authority`
//! from the picked endpoint's hostname (gRFC A81).

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::{
    BuildContext, CallCounter, EndpointId, EndpointPicker, EndpointState, GracefulSwitch, Hostname,
    LbConfig, LoadBalancer, Locality, Output, PickArgs, PickResult, PolicyBuilder, Registry,
    Update, config_of, locality_label,
};
use grpc_compio::client::lb::{LoadReport, SubchannelState};
use http::uri::Authority;
use serde_json::{Map, Value};

use super::{AutoHostRewrite, child_policy, string_field};
use crate::resource::cluster::MetricPropagation;

pub(super) const NAME: &str = "xds_cluster_impl_experimental";

/// The default limit on a cluster's concurrent requests.
const DEFAULT_MAX_REQUESTS: u64 = 1024;

pub(super) struct Builder {
    pub(super) loads: Rc<LoadStore>,
}

impl PolicyBuilder for Builder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        registry: &Registry,
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let cluster = string_field(config, "cluster", path, errors);
        let eds_service_name = match config.get("edsServiceName") {
            Some(Value::String(s)) => s.clone(),
            None => String::new(),
            Some(_) => {
                errors.add(
                    &FieldErrors::field(path, "edsServiceName"),
                    "must be a string",
                );
                String::new()
            }
        };
        let max_requests = match config.get("maxConcurrentRequests") {
            None => DEFAULT_MAX_REQUESTS,
            Some(v) => match v.as_u64() {
                Some(n) => n,
                None => {
                    errors.add(
                        &FieldErrors::field(path, "maxConcurrentRequests"),
                        "must be a non-negative integer",
                    );
                    DEFAULT_MAX_REQUESTS
                }
            },
        };
        let mut drops = Vec::new();
        if let Some(list) = config.get("dropCategories") {
            let drops_path = FieldErrors::field(path, "dropCategories");
            match list.as_array() {
                Some(list) => {
                    for (i, d) in list.iter().enumerate() {
                        let category = d.get("category").and_then(Value::as_str);
                        let per_million = d.get("requestsPerMillion").and_then(Value::as_u64);
                        match (category, per_million) {
                            (Some(c), Some(p)) if p <= 1_000_000 => {
                                drops.push((c.to_owned(), p as u32))
                            }
                            _ => errors.add(
                                &format!("{drops_path}[{i}]"),
                                "needs a category and requestsPerMillion of at most 1000000",
                            ),
                        }
                    }
                }
                None => errors.add(&drops_path, "must be an array"),
            }
        }
        let report_load = match config.get("lrsLoadReportingServer") {
            None => false,
            Some(Value::Object(_)) => true,
            Some(_) => {
                errors.add(
                    &FieldErrors::field(path, "lrsLoadReportingServer"),
                    "must be an object",
                );
                false
            }
        };
        let propagation = match config.get("lrsBackendMetricPropagation") {
            None => MetricPropagation::default(),
            Some(v) => MetricPropagation::from_json(v).unwrap_or_else(|| {
                errors.add(
                    &FieldErrors::field(path, "lrsBackendMetricPropagation"),
                    "must be a metric propagation",
                );
                MetricPropagation::default()
            }),
        };
        let child = child_policy(config, "childPolicy", path, registry, errors)?;
        let cluster = cluster?;
        let load = self.loads.cluster(&cluster, &eds_service_name);
        Some(Rc::new(Config {
            cluster,
            max_requests,
            drops,
            report_load,
            propagation,
            load,
            child,
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    cluster: String,
    max_requests: u64,
    drops: Vec<(String, u32)>,
    report_load: bool,
    /// The ORCA metrics load reports carry (gRFC A85).
    propagation: MetricPropagation,
    load: Rc<ClusterLoad>,
    child: Rc<dyn LbConfig>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(ClusterImpl {
            child: GracefulSwitch::new(ctx.clone()),
            config: None,
            localities: HashMap::new(),
            hostnames: Rc::default(),
            labels: Rc::default(),
            rng: Rc::new(Cell::new(ctx.seed() | 1)),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct ClusterImpl {
    child: GracefulSwitch,
    config: Option<Config>,
    /// Each endpoint's locality load, when load is reported.
    localities: HashMap<EndpointId, Rc<LocalityLoad>>,
    /// Each endpoint's hostname as an authority, for routes that rewrite
    /// it (gRFC A81).
    hostnames: Rc<HashMap<EndpointId, Authority>>,
    /// Each endpoint's `grpc.lb.locality` label (gRFC A78).
    labels: Rc<HashMap<EndpointId, Rc<str>>>,
    rng: Rc<Cell<u64>>,
}

impl ClusterImpl {
    /// Wraps the child's picker, if it published one.
    fn wrap(&self, out: &mut Output) {
        let (Some(update), Some(config)) = (out.state.take(), &self.config) else {
            return;
        };
        let picker = Rc::new(Picker {
            cluster: Rc::from(config.cluster.as_str()),
            child: update.picker,
            drops: config.drops.clone(),
            max_requests: config.max_requests,
            load: config.load.clone(),
            report_load: config.report_load,
            localities: self.localities.clone(),
            hostnames: self.hostnames.clone(),
            labels: self.labels.clone(),
            rng: self.rng.clone(),
        });
        out.publish(update.state, picker);
    }
}

impl LoadBalancer for ClusterImpl {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        if let Ok(endpoints) = &update.endpoints {
            self.localities.clear();
            self.hostnames = Rc::new(endpoints.iter().filter_map(hostname_of).collect());
            let mut labels: HashMap<EndpointId, Rc<str>> = HashMap::new();
            // Endpoints of one locality share its label.
            let mut by_name: HashMap<Rc<str>, Rc<str>> = HashMap::new();
            for e in endpoints {
                if let Some(l) = e.attributes.get::<Locality>() {
                    let label = by_name
                        .entry(l.name.clone())
                        .or_insert_with(|| Rc::from(locality_label(&l.name)));
                    labels.insert(e.id, label.clone());
                }
            }
            self.labels = Rc::new(labels);
            if config.report_load {
                for e in endpoints {
                    let name: Rc<str> = e
                        .attributes
                        .get::<Locality>()
                        .map(|l| l.name.clone())
                        .unwrap_or_else(|| Rc::from(""));
                    let l = config
                        .load
                        .localities
                        .borrow_mut()
                        .entry(name)
                        .or_default()
                        .clone();
                    self.localities.insert(e.id, l);
                }
            }
        }
        let child = config.child.clone();
        self.config = Some(config);
        let r = self.child.update(
            Update::new(update.endpoints, child).with_attributes(update.attributes),
            now,
            out,
        );
        self.wrap(out);
        r
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.child.endpoint_state(id, state, now, out);
        self.wrap(out);
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        // A call's ORCA report counts toward its endpoint's locality
        // (gRFC A64, A85); only calls' trailers bring reports here.
        if let (Some(config), Some(locality)) = (&self.config, self.localities.get(&id))
            && config.report_load
        {
            locality.record(report, &config.propagation);
        }
        self.child.load_report(id, report, now, out);
        self.wrap(out);
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        self.child.exit_idle(now, out);
        self.wrap(out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.child.timer(now, out);
        self.wrap(out);
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.child.poll_timeout()
    }
}

/// An endpoint's hostname as an authority, if it has one that is valid as
/// one. An invalid one is left out: its calls keep the channel's authority.
fn hostname_of(endpoint: &EndpointState) -> Option<(EndpointId, Authority)> {
    let Hostname(name) = endpoint.attributes.get::<Hostname>()?;
    match name.parse::<Authority>() {
        Ok(authority) => Some((endpoint.id, authority)),
        Err(e) => {
            tracing::debug!(hostname = %name, error = %e, "endpoint hostname is not a valid authority");
            None
        }
    }
}

struct Picker {
    cluster: Rc<str>,
    child: Rc<dyn EndpointPicker>,
    drops: Vec<(String, u32)>,
    max_requests: u64,
    load: Rc<ClusterLoad>,
    report_load: bool,
    localities: HashMap<EndpointId, Rc<LocalityLoad>>,
    hostnames: Rc<HashMap<EndpointId, Authority>>,
    labels: Rc<HashMap<EndpointId, Rc<str>>>,
    rng: Rc<Cell<u64>>,
}

impl Picker {
    /// A random number in `0..1_000_000` (xorshift).
    fn random_per_million(&self) -> u32 {
        let mut x = self.rng.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng.set(x);
        (x % 1_000_000) as u32
    }
}

impl EndpointPicker for Picker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        for (category, per_million) in &self.drops {
            if self.random_per_million() < *per_million {
                if self.report_load {
                    *self
                        .load
                        .drops
                        .borrow_mut()
                        .entry(category.clone())
                        .or_default() += 1;
                }
                // A drop, not a failure: wait-for-ready calls fail too, as in
                // C++ (xds_cluster_impl.cc returns PickResult::Drop).
                return PickResult::Drop(Status::unavailable(format!(
                    "call dropped by load balancing policy: {category}"
                )));
            }
        }
        match self.child.pick(call) {
            PickResult::Ready(mut picked) => {
                let endpoint = picked.endpoint;
                if self.load.in_flight.outstanding() >= self.max_requests {
                    if self.report_load {
                        self.load
                            .uncategorized_drops
                            .set(self.load.uncategorized_drops.get() + 1);
                    }
                    // The child's tracker is dropped: the call never ran. A drop,
                    // as C++'s circuit breaker drops.
                    return PickResult::Drop(Status::unavailable(format!(
                        "call dropped: cluster {} has {} requests in flight, its limit",
                        self.cluster, self.max_requests
                    )));
                }
                picked.tracker.track(self.load.in_flight.clone());
                if let Some(l) = self.localities.get(&endpoint) {
                    l.issued.set(l.issued.get() + 1);
                    picked.tracker.track(l.calls.clone());
                }
                // The route asks for the endpoint's hostname as the
                // authority; an endpoint without one keeps the channel's.
                if call.extensions.get::<AutoHostRewrite>().is_some()
                    && let Some(authority) = self.hostnames.get(&endpoint)
                {
                    picked = picked.with_authority(authority.clone());
                }
                if let Some(label) = self.labels.get(&endpoint) {
                    picked = picked.with_locality(label.clone());
                }
                PickResult::Ready(picked)
            }
            other => other,
        }
    }
}

mod load;

pub use self::load::*;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod more_tests;
