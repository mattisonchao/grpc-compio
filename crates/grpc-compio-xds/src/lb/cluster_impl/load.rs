use super::*;

/// The calls of the clusters of one or more channels: concurrent requests
/// per cluster (for circuit breaking), and for clusters that report load,
/// drops and per-locality outcomes.
///
/// Calls write the counts as they are picked and finish; the load reporter
/// reads them (see [`LoadStore::take`]).
#[derive(Debug, Default)]
pub struct LoadStore {
    pub(super) clusters: RefCell<BTreeMap<(String, String), Rc<ClusterLoad>>>,
}

/// The counts of one cluster (and EDS service name).
#[derive(Debug, Default)]
pub struct ClusterLoad {
    /// Calls in flight, for circuit breaking.
    pub(super) in_flight: Rc<CallCounter>,
    pub(super) drops: RefCell<BTreeMap<String, u64>>,
    pub(super) uncategorized_drops: Cell<u64>,
    pub(super) localities: RefCell<BTreeMap<Rc<str>, Rc<LocalityLoad>>>,
}

#[derive(Debug, Default)]
pub(super) struct LocalityLoad {
    pub(super) calls: Rc<CallCounter>,
    pub(super) issued: Cell<u64>,
    /// ORCA metrics from the calls' trailers, as the cluster propagates
    /// them (gRFC A64, A85).
    pub(super) metrics: RefCell<LocalityMetrics>,
}

#[derive(Debug, Default)]
pub(super) struct LocalityMetrics {
    pub(super) cpu: MetricStats,
    pub(super) mem: MetricStats,
    pub(super) application: MetricStats,
    pub(super) named: BTreeMap<String, MetricStats>,
}

impl LocalityLoad {
    /// Adds one call's ORCA `report` as `propagation` says.
    pub(super) fn record(&self, report: &LoadReport, propagation: &MetricPropagation) {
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
    pub(super) fn add(&mut self, value: f64) {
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
    pub(super) fn cluster(&self, cluster: &str, eds_service_name: &str) -> Rc<ClusterLoad> {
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
