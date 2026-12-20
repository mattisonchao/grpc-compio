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
use grpc_compio::client::lb::{
    BuildContext, CallCounter, EndpointId, EndpointPicker, EndpointState, FieldErrors,
    GracefulSwitch, Hostname, LbConfig, LoadBalancer, LoadReport, Locality, Output, PickArgs,
    PickResult, PolicyBuilder, Registry, SubchannelState, Update, config_of, locality_label,
};
use http::uri::Authority;
use serde_json::{Map, Value};

use super::{AutoHostRewrite, child_policy, string_field};
use crate::resource::cluster::MetricPropagation;

pub(super) const NAME: &str = "xds_cluster_impl_experimental";

/// The default limit on a cluster's concurrent requests.
const DEFAULT_MAX_REQUESTS: u64 = 1024;

/// The calls of the clusters of one or more channels: concurrent requests
/// per cluster (for circuit breaking), and for clusters that report load,
/// drops and per-locality outcomes.
///
/// Calls write the counts as they are picked and finish; the load reporter
/// reads them (see [`LoadStore::take`]).
#[derive(Debug, Default)]
pub struct LoadStore {
    clusters: RefCell<BTreeMap<(String, String), Rc<ClusterLoad>>>,
}

/// The counts of one cluster (and EDS service name).
#[derive(Debug, Default)]
pub struct ClusterLoad {
    /// Calls in flight, for circuit breaking.
    in_flight: Rc<CallCounter>,
    drops: RefCell<BTreeMap<String, u64>>,
    uncategorized_drops: Cell<u64>,
    localities: RefCell<BTreeMap<Rc<str>, Rc<LocalityLoad>>>,
}

#[derive(Debug, Default)]
struct LocalityLoad {
    calls: Rc<CallCounter>,
    issued: Cell<u64>,
    /// ORCA metrics from the calls' trailers, as the cluster propagates
    /// them (gRFC A64, A85).
    metrics: RefCell<LocalityMetrics>,
}

#[derive(Debug, Default)]
struct LocalityMetrics {
    cpu: MetricStats,
    mem: MetricStats,
    application: MetricStats,
    named: BTreeMap<String, MetricStats>,
}

impl LocalityLoad {
    /// Adds one call's ORCA `report` as `propagation` says.
    fn record(&self, report: &LoadReport, propagation: &MetricPropagation) {
        let mut m = self.metrics.borrow_mut();
        if propagation.cpu_utilization() {
            m.cpu.add(report.cpu_utilization);
        }
        if propagation.mem_utilization() {
            m.mem.add(report.mem_utilization);
        }
        if propagation.application_utilization() {
            m.application.add(report.application_utilization);
        }
        for (key, value) in report.named_metrics.iter() {
            if let Some(name) = propagation.named_metric(key) {
                m.named.entry(name).or_default().add(*value);
            }
        }
    }
}

/// One metric over the calls that reported it since the last report.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct MetricStats {
    /// Calls that reported the metric.
    pub requests: u64,
    /// The sum of their values.
    pub total: f64,
}

impl MetricStats {
    fn add(&mut self, value: f64) {
        self.requests += 1;
        self.total += value;
    }
}

/// The load of one cluster since the last [`LoadStore::take`].
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct ClusterStats {
    /// The cluster.
    pub cluster: String,
    /// Its EDS service name, if it has one.
    pub eds_service_name: String,
    /// Drops by category.
    pub drops: BTreeMap<String, u64>,
    /// Drops by circuit breaking.
    pub uncategorized_drops: u64,
    /// Per locality (by its JSON name).
    pub localities: BTreeMap<String, LocalityStats>,
}

/// The calls of one locality since the last report.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct LocalityStats {
    /// Calls that ended OK.
    pub succeeded: u64,
    /// Calls that ended with an error.
    pub errored: u64,
    /// Calls open right now.
    pub in_progress: u64,
    /// Calls sent.
    pub issued: u64,
    /// ORCA `cpu_utilization`, when the cluster propagates it (gRFC A85).
    pub cpu_utilization: MetricStats,
    /// ORCA `mem_utilization`, when propagated.
    pub mem_utilization: MetricStats,
    /// ORCA `application_utilization`, when propagated.
    pub application_utilization: MetricStats,
    /// ORCA named metrics, by the name load reports give them
    /// (`named_metrics.<key>`; the key alone in A64's legacy mode).
    pub named_metrics: BTreeMap<String, MetricStats>,
}

impl LoadStore {
    fn cluster(&self, cluster: &str, eds_service_name: &str) -> Rc<ClusterLoad> {
        self.clusters
            .borrow_mut()
            .entry((cluster.to_owned(), eds_service_name.to_owned()))
            .or_default()
            .clone()
    }

    /// The load of every cluster since the last call, and resets it. Only
    /// the load reporter calls this.
    pub fn take(&self) -> Vec<ClusterStats> {
        let mut out = Vec::new();
        for ((cluster, eds), load) in self.clusters.borrow().iter() {
            let mut stats = ClusterStats {
                cluster: cluster.clone(),
                eds_service_name: eds.clone(),
                drops: std::mem::take(&mut *load.drops.borrow_mut()),
                uncategorized_drops: load.uncategorized_drops.take(),
                localities: BTreeMap::new(),
            };
            for (name, l) in load.localities.borrow().iter() {
                let (succeeded, errored) = l.calls.take_results();
                let m = std::mem::take(&mut *l.metrics.borrow_mut());
                let s = LocalityStats {
                    succeeded,
                    errored,
                    in_progress: l.calls.outstanding(),
                    issued: l.issued.take(),
                    cpu_utilization: m.cpu,
                    mem_utilization: m.mem,
                    application_utilization: m.application,
                    named_metrics: m.named,
                };
                if s != LocalityStats::default() {
                    stats.localities.insert(name.to_string(), s);
                }
            }
            if !stats.drops.is_empty()
                || stats.uncategorized_drops > 0
                || !stats.localities.is_empty()
            {
                out.push(stats);
            }
        }
        out
    }
}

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
        let telemetry = telemetry_labels(config, path, errors);
        let child = child_policy(config, "childPolicy", path, registry, errors)?;
        let cluster = cluster?;
        let mut call_labels = vec![(
            grpc_compio::metrics::BACKEND_SERVICE,
            Rc::<str>::from(cluster.as_str()),
        )];
        call_labels.extend(telemetry);
        let load = self.loads.cluster(&cluster, &eds_service_name);
        Some(Rc::new(Config {
            cluster,
            max_requests,
            drops,
            report_load,
            propagation,
            load,
            child,
            call_labels: Rc::from(call_labels),
        }))
    }
}

/// The CSM service labels of the config's `telemetryLabels` (the
/// cluster's `com.google.csm.telemetry_labels` metadata), as optional
/// labels.
fn telemetry_labels(
    config: &Map<String, Value>,
    path: &str,
    errors: &mut FieldErrors,
) -> Vec<(&'static str, Rc<str>)> {
    let Some(labels) = config.get("telemetryLabels") else {
        return Vec::new();
    };
    let Some(labels) = labels.as_object() else {
        errors.add(
            &FieldErrors::field(path, "telemetryLabels"),
            "must be an object",
        );
        return Vec::new();
    };
    let mut out = Vec::new();
    for (field, label) in [
        ("service_name", "csm.service_name"),
        ("service_namespace", "csm.service_namespace_name"),
    ] {
        if let Some(value) = labels.get(field).and_then(Value::as_str) {
            out.push((label, Rc::from(value)));
        }
    }
    out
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
    /// The optional labels every pick gives its call: the backend service
    /// (gRFC A89) and the CSM service labels.
    call_labels: Rc<[(&'static str, Rc<str>)]>,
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
            call_labels: config.call_labels.clone(),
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
    call_labels: Rc<[(&'static str, Rc<str>)]>,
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
                for (key, value) in self.call_labels.iter() {
                    picked = picked.with_label(key, value.clone());
                }
                PickResult::Ready(picked)
            }
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use grpc_compio::client::lb::{Attributes, EndpointState, Picked};

    use super::super::testing::{Harness, S, endpoint_under};
    use super::*;

    fn in_locality(id: EndpointId, name: &str) -> EndpointState {
        let mut e = endpoint_under(id, &[]);
        e.attributes = Attributes::new().with(Locality::new(name, 1));
        e
    }

    fn config(extra: &str) -> String {
        format!(
            r#"[{{"xds_cluster_impl_experimental": {{"cluster": "c", "edsServiceName": "svc",
                {extra} "childPolicy": [{{"round_robin": {{}}}}]}}}}]"#
        )
    }

    fn pick(h: &Harness) -> Result<Picked, String> {
        match h.pick_with(&http::Extensions::new()) {
            PickResult::Ready(p) => Ok(p),
            PickResult::Fail(s) | PickResult::Drop(s) => Err(s.message().to_owned()),
            other => panic!("{other:?}"),
        }
    }

    /// ORCA reports count per locality only when load is reported, as the
    /// propagation says; the legacy mode keeps every named metric under its
    /// own name, and a malformed propagation is a config error.
    #[test]
    fn orca_reports_count_per_locality() {
        let mut report = LoadReport::default();
        report.cpu_utilization = 0.25;
        report.named_metrics = Rc::from(vec![(Box::from("q"), 1.5)]);
        let legacy = MetricPropagation::legacy().to_json();
        let mut h = Harness::new(&config(&format!(
            r#""lrsLoadReportingServer": {{}}, "lrsBackendMetricPropagation": {legacy},"#
        )));
        h.update(vec![in_locality(1, "l")]).unwrap();
        h.load_report(1, &report);
        // An endpoint without a locality counts nowhere.
        h.load_report(9, &report);
        let s = h.loads.take();
        let l = &s[0].localities["l"];
        assert_eq!(l.named_metrics["q"].requests, 1);
        assert_eq!(l.named_metrics["q"].total, 1.5);
        assert_eq!(l.cpu_utilization, MetricStats::default());

        // Without load reporting, nothing is counted.
        let mut h = Harness::new(&config(&format!(
            r#""lrsBackendMetricPropagation": {legacy},"#
        )));
        h.update(vec![in_locality(1, "l")]).unwrap();
        h.load_report(1, &report);
        assert!(h.loads.take().is_empty());

        let e = Harness::config_errors(&config(r#""lrsBackendMetricPropagation": [],"#));
        assert!(
            e.iter()
                .any(|(f, _)| f.ends_with("lrsBackendMetricPropagation")),
            "{e:?}"
        );
    }

    /// A85: each utilization the propagation names counts on its own, and
    /// named metrics go under `named_metrics.<key>` only when listed.
    #[test]
    fn orca_utilizations_count_as_propagated() {
        let mut report = LoadReport::default();
        report.cpu_utilization = 0.25;
        report.mem_utilization = 0.5;
        report.application_utilization = 0.75;
        report.named_metrics = Rc::from(vec![(Box::from("q"), 1.5), (Box::from("x"), 2.0)]);
        let names = [
            "cpu_utilization",
            "mem_utilization",
            "application_utilization",
            "named_metrics.q",
        ]
        .map(str::to_owned);
        let propagation = MetricPropagation::parse(&names).to_json();
        let mut h = Harness::new(&config(&format!(
            r#""lrsLoadReportingServer": {{}}, "lrsBackendMetricPropagation": {propagation},"#
        )));
        h.update(vec![in_locality(1, "l")]).unwrap();
        h.load_report(1, &report);
        h.load_report(1, &report);
        let s = h.loads.take();
        let l = &s[0].localities["l"];
        assert_eq!(
            (l.cpu_utilization.requests, l.cpu_utilization.total),
            (2, 0.5)
        );
        assert_eq!(
            (l.mem_utilization.requests, l.mem_utilization.total),
            (2, 1.0)
        );
        assert_eq!(
            (
                l.application_utilization.requests,
                l.application_utilization.total
            ),
            (2, 1.5)
        );
        assert_eq!(
            l.named_metrics.keys().collect::<Vec<_>>(),
            ["named_metrics.q"]
        );
        assert_eq!(l.named_metrics["named_metrics.q"].total, 3.0);
    }

    #[test]
    fn a_rewriting_route_names_the_picked_endpoints_hostname() {
        let named = |id, hostname: &str| {
            let mut e = endpoint_under(id, &[]);
            e.attributes = Attributes::new().with(Hostname(Rc::from(hostname)));
            e
        };
        let mut h = Harness::new(&config(""));
        // 2 has no hostname; 3's is not a valid authority.
        h.update(vec![
            named(1, "one.example:8443"),
            endpoint_under(2, &[]),
            named(3, "not a host"),
        ])
        .unwrap();
        h.ready([1, 2, 3]);
        let authorities = |ext: &http::Extensions| {
            let mut seen = BTreeMap::new();
            for _ in 0..6 {
                let PickResult::Ready(p) = h.pick_with(ext) else {
                    panic!("not ready")
                };
                seen.insert(p.endpoint, p.authority().map(|a| a.to_string()));
            }
            seen
        };
        let mut rewrite = http::Extensions::new();
        rewrite.insert(AutoHostRewrite);
        assert_eq!(
            authorities(&rewrite),
            BTreeMap::from([
                (1, Some("one.example:8443".to_owned())),
                (2, None),
                (3, None)
            ])
        );
        // A route that does not ask keeps every call's authority.
        assert_eq!(
            authorities(&http::Extensions::new()),
            BTreeMap::from([(1, None), (2, None), (3, None)])
        );
    }

    #[test]
    fn circuit_breaking() {
        let mut h = Harness::new(&config(
            r#""maxConcurrentRequests": 2, "lrsLoadReportingServer": {},"#,
        ));
        h.update(vec![in_locality(1, "a"), in_locality(2, "b")])
            .unwrap();
        h.ready([1, 2]);
        assert!(matches!(h.state(), S::Ready));
        let p1 = pick(&h).unwrap();
        let p2 = pick(&h).unwrap();
        assert!(pick(&h).unwrap_err().contains("in flight, its limit"));
        p1.tracker.finish(true);
        let p3 = pick(&h).unwrap();
        p2.tracker.finish(false);
        p3.tracker.finish(true);

        let stats = h.loads.take();
        assert_eq!(stats.len(), 1);
        let s = &stats[0];
        assert_eq!(
            (s.cluster.as_str(), s.eds_service_name.as_str()),
            ("c", "svc")
        );
        assert_eq!(s.uncategorized_drops, 1);
        let total: (u64, u64, u64) = s.localities.values().fold((0, 0, 0), |a, l| {
            (a.0 + l.succeeded, a.1 + l.errored, a.2 + l.issued)
        });
        assert_eq!(total, (2, 1, 3));
        assert!(s.localities.values().all(|l| l.in_progress == 0));
        // Taken: the next report starts from zero.
        assert!(h.loads.take().is_empty());
    }

    #[test]
    fn in_progress_calls_stay_reported() {
        let mut h = Harness::new(&config(r#""lrsLoadReportingServer": {},"#));
        h.update(vec![in_locality(1, "a")]).unwrap();
        h.ready([1]);
        let open = pick(&h).unwrap();
        let s = h.loads.take();
        assert_eq!(s[0].localities["a"].in_progress, 1);
        assert_eq!(s[0].localities["a"].issued, 1);
        let s = h.loads.take();
        assert_eq!(s[0].localities["a"].in_progress, 1);
        assert_eq!(s[0].localities["a"].issued, 0);
        open.tracker.finish(true);
        assert_eq!(h.loads.take()[0].localities["a"].succeeded, 1);
    }

    #[test]
    fn drops() {
        let mut h = Harness::new(&config(
            r#""lrsLoadReportingServer": {}, "dropCategories": [
                {"category": "lb", "requestsPerMillion": 300000},
                {"category": "all", "requestsPerMillion": 1000000}],"#,
        ));
        h.update(vec![in_locality(1, "a")]).unwrap();
        h.ready([1]);
        let mut lb = 0;
        for _ in 0..1000 {
            let e = pick(&h).unwrap_err();
            if e.ends_with(": lb") {
                lb += 1;
            } else {
                assert!(e.ends_with(": all"), "{e}");
            }
        }
        assert!((220..380).contains(&lb), "{lb}");
        let s = &h.loads.take()[0];
        assert_eq!(s.drops["lb"], lb);
        assert_eq!(s.drops["all"], 1000 - lb);
    }

    #[test]
    fn no_load_reporting_counts_nothing() {
        let mut h = Harness::new(&config(
            r#""dropCategories": [{"category": "x", "requestsPerMillion": 1000000}],"#,
        ));
        h.update(vec![in_locality(1, "a")]).unwrap();
        h.ready([1]);
        assert!(pick(&h).is_err());
        assert!(h.loads.take().is_empty());
    }

    #[test]
    fn config_errors() {
        let e = Harness::config_errors(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "dropCategories": [{"category": "x", "requestsPerMillion": 2000000}],
                "maxConcurrentRequests": -1, "lrsLoadReportingServer": 1,
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        let fields: Vec<_> = e.iter().map(|(f, _)| f.as_str()).collect();
        assert!(
            fields.iter().any(|f| f.ends_with("dropCategories[0]")),
            "{e:?}"
        );
        assert!(
            fields.iter().any(|f| f.ends_with("maxConcurrentRequests")),
            "{e:?}"
        );
        assert!(
            fields.iter().any(|f| f.ends_with("lrsLoadReportingServer")),
            "{e:?}"
        );
    }
}

#[cfg(test)]
mod more_tests {
    use grpc_compio::client::lb::{Attributes, EndpointState, Picked};

    use super::super::testing::{Harness, S, endpoint_under};
    use super::*;

    fn in_locality(id: EndpointId) -> EndpointState {
        let mut e = endpoint_under(id, &[]);
        e.attributes = Attributes::new().with(Locality::new("l", 1));
        e
    }

    fn config(max: u64) -> String {
        format!(
            r#"[{{"xds_cluster_impl_experimental": {{"cluster": "c", "maxConcurrentRequests": {max},
                "lrsLoadReportingServer": {{}}, "childPolicy": [{{"round_robin": {{}}}}]}}}}]"#
        )
    }

    fn pick(h: &Harness) -> PickResult {
        h.pick_with(&http::Extensions::new())
    }

    fn ready(h: &Harness) -> Picked {
        match pick(h) {
            PickResult::Ready(p) => p,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_limit_is_shared_by_a_clusters_priorities() {
        // Two priorities of one cluster: two policy instances, one count.
        let loads = Rc::new(LoadStore::default());
        let mut p0 = Harness::with_loads(&config(2), loads.clone());
        let mut p1 = Harness::with_loads(&config(2), loads);
        p0.update(vec![in_locality(1)]).unwrap();
        p1.update(vec![in_locality(2)]).unwrap();
        p0.ready([1]);
        p1.ready([2]);
        let a = ready(&p0);
        let b = ready(&p1);
        assert!(matches!(pick(&p0), PickResult::Drop(_)));
        assert!(matches!(pick(&p1), PickResult::Drop(_)));
        drop(a);
        let c = ready(&p1);
        // Two circuit-breaker drops were counted for the cluster.
        assert_eq!(p0.loads.take()[0].uncategorized_drops, 2);
        drop((b, c));
    }

    #[test]
    fn cancelled_calls_free_their_slot() {
        let mut h = Harness::new(&config(1));
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let p = ready(&h);
        assert!(matches!(pick(&h), PickResult::Drop(_)));
        // The call ends without an outcome (cancelled): the slot is free.
        drop(p);
        let p = ready(&h);
        let s = h.loads.take();
        let l = &s[0].localities["l"];
        assert_eq!(
            (l.succeeded, l.errored, l.in_progress, l.issued),
            (0, 0, 1, 2)
        );
        drop(p);
    }

    #[test]
    fn queued_picks_count_nothing() {
        let mut h = Harness::new(&config(1));
        h.update(vec![in_locality(1)]).unwrap();
        assert!(!matches!(h.state(), S::Ready));
        assert!(!matches!(
            pick(&h),
            PickResult::Ready(_) | PickResult::Fail(_) | PickResult::Drop(_)
        ));
        assert!(h.loads.take().is_empty());
    }

    #[test]
    fn a_new_limit_applies_to_calls_in_flight() {
        let mut h = Harness::new(&config(3));
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let calls: Vec<_> = (0..3).map(|_| ready(&h)).collect();
        // Lower the limit: the three calls in flight count against it.
        h.reconfigure(&config(2), vec![in_locality(1)]).unwrap();
        assert!(matches!(pick(&h), PickResult::Drop(_)));
        drop(calls);
        ready(&h).tracker.finish(true);
    }

    #[test]
    fn drops_apply_before_the_child_is_ready() {
        let mut h = Harness::new(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "dropCategories": [{"category": "all", "requestsPerMillion": 1000000}],
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        h.update(vec![in_locality(1)]).unwrap();
        match pick(&h) {
            PickResult::Drop(s) => {
                assert_eq!(s.code(), grpc_compio::Code::Unavailable);
                assert!(s.message().ends_with(": all"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn picks_name_the_endpoints_locality() {
        let mut h = Harness::new(&config(10));
        let mut zoned = endpoint_under(2, &[]);
        zoned.attributes = Attributes::new().with(Locality::new(
            r#"{"region":"r","zone":"z","subZone":"s"}"#,
            1,
        ));
        h.update(vec![zoned]).unwrap();
        h.ready([2]);
        let p = ready(&h);
        assert_eq!(p.locality(), Some("{region=r, zone=z, sub_zone=s}"));
        // An endpoint without a locality names none.
        let mut h = Harness::new(&config(10));
        h.update(vec![endpoint_under(3, &[])]).unwrap();
        h.ready([3]);
        assert_eq!(ready(&h).locality(), None);
    }

    /// Config fields of the wrong JSON type are rejected, each by name.
    #[test]
    fn rejects_fields_of_the_wrong_type() {
        for (extra, field, want) in [
            (
                r#""edsServiceName": 1,"#,
                "edsServiceName",
                "must be a string",
            ),
            (
                r#""dropCategories": {},"#,
                "dropCategories",
                "must be an array",
            ),
        ] {
            let e = Harness::config_errors(&format!(
                r#"[{{"xds_cluster_impl_experimental": {{"cluster": "c", {extra}
                    "childPolicy": [{{"round_robin": {{}}}}]}}}}]"#
            ));
            assert_eq!(e.len(), 1, "{extra}: {e:?}");
            assert!(e[0].0.ends_with(field), "{extra}: {e:?}");
            assert_eq!(e[0].1, want, "{extra}");
        }
    }

    /// Circuit breaking without load reporting drops the call but counts
    /// nothing.
    #[test]
    fn circuit_breaking_without_load_reporting_counts_nothing() {
        let mut h = Harness::new(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c", "maxConcurrentRequests": 1,
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let p = ready(&h);
        match pick(&h) {
            PickResult::Drop(s) => assert!(s.message().contains("its limit"), "{s:?}"),
            other => panic!("{other:?}"),
        }
        drop(p);
        assert!(h.loads.take().is_empty());
    }

    /// A resolver error keeps the endpoints, their localities and the
    /// load counted for them.
    #[test]
    fn a_resolver_error_keeps_the_endpoints() {
        let mut h = Harness::new(&config(10));
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let _ = h.update_error(Status::unavailable("resolver down"));
        let p = ready(&h);
        assert_eq!(p.endpoint, 1);
        p.tracker.finish(true);
        assert_eq!(h.loads.take()[0].localities["l"].succeeded, 1);
    }

    /// When the child publishes nothing, neither does cluster_impl.
    #[test]
    fn nothing_is_published_when_the_child_publishes_nothing() {
        let mut h = Harness::new(&config(10));
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let n = h.publishes;
        h.ready([9]);
        assert_eq!(h.publishes, n);
    }

    /// Exiting idle reaches the child: an idle pick_first connects again,
    /// and its picker is wrapped.
    #[test]
    fn exit_idle_reaches_the_child() {
        let mut h = Harness::new(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "childPolicy": [{"pick_first": {}}]}}]"#,
        );
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        h.idle([1]);
        assert!(matches!(h.state(), S::Idle), "{:?}", h.state());
        h.take_connects();
        h.exit_idle();
        assert!(matches!(h.state(), S::Connecting), "{:?}", h.state());
        assert_eq!(h.take_connects(), [1]);
    }

    /// What the child publishes on a load report is wrapped: the
    /// cluster's drops still apply.
    #[test]
    fn load_reports_republish_wrapped() {
        let mut h = Harness::new(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "dropCategories": [{"category": "all", "requestsPerMillion": 1000000}],
                "childPolicy": [{"xds_override_host_experimental": {
                    "childPolicy": [{"round_robin": {}}]}}]}}]"#,
        );
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let dropped =
            |h: &Harness| matches!(pick(h), PickResult::Drop(s) if s.message().ends_with(": all"));
        let n = h.publishes;
        h.load_report(1, &LoadReport::default());
        assert_eq!(h.publishes, n + 1);
        assert!(dropped(&h));
    }

    /// The child's timers run through cluster_impl, and what they publish
    /// is wrapped: a priority failing over names the picked locality.
    #[test]
    fn child_timers_run_and_publish_wrapped() {
        let mut h = Harness::new(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "childPolicy": [{"priority_experimental": {
                    "children": {
                        "p0": {"config": [{"round_robin": {}}]},
                        "p1": {"config": [{"round_robin": {}}]}},
                    "priorities": ["p0", "p1"]}}]}}]"#,
        );
        let under = |id, p: &str| {
            let mut e = endpoint_under(id, &[p]);
            e.attributes = Attributes::new().with(Locality::new(
                r#"{"region":"r","zone":"z","subZone":""}"#,
                1,
            ));
            e
        };
        h.update(vec![under(1, "p0"), under(2, "p1")]).unwrap();
        let at = h.poll_timeout().expect("a failover timer");
        h.timer_at(at);
        h.ready([2]);
        let p = ready(&h);
        assert_eq!(p.endpoint, 2);
        assert_eq!(p.locality(), Some("{region=r, zone=z, sub_zone=}"));
    }

    #[test]
    fn picks_carry_the_backend_service_and_the_csm_service_labels() {
        let labelled = r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
            "telemetryLabels": {"service_name": "svc", "service_namespace": "ns", "other": "x"},
            "childPolicy": [{"round_robin": {}}]}}]"#;
        let mut h = Harness::new(labelled);
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let p = ready(&h);
        assert_eq!(p.label("grpc.lb.backend_service"), Some("c"));
        assert_eq!(p.label("csm.service_name"), Some("svc"));
        assert_eq!(p.label("csm.service_namespace_name"), Some("ns"));
        let keys: Vec<&str> = p.labels().map(|(k, _)| k).collect();
        assert_eq!(
            keys,
            [
                "grpc.lb.locality",
                "grpc.lb.backend_service",
                "csm.service_name",
                "csm.service_namespace_name"
            ],
            "no other labels"
        );
        // Without telemetry labels: only the backend service.
        let mut h = Harness::new(&config(10));
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let p = ready(&h);
        assert_eq!(p.label("grpc.lb.backend_service"), Some("c"));
        assert_eq!(p.label("csm.service_name"), None);
        // Labels that aren't an object are a config error.
        let e = Harness::config_errors(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c", "telemetryLabels": 1,
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        assert!(
            e.iter().any(|(f, _)| f.ends_with("telemetryLabels")),
            "{e:?}"
        );
        // Only a service name: no namespace label.
        let mut h = Harness::new(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "telemetryLabels": {"service_name": "svc"}, "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        h.update(vec![in_locality(1)]).unwrap();
        h.ready([1]);
        let p = ready(&h);
        assert_eq!(p.label("csm.service_name"), Some("svc"));
        assert_eq!(p.label("csm.service_namespace_name"), None);
    }
}
