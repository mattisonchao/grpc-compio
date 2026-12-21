//! weighted_round_robin (gRFC A58): round_robin where each endpoint's share
//! of calls follows a weight computed from its ORCA load reports, scheduled
//! by earliest deadline first.
//!
//! An endpoint's weight is `qps / (utilization + eps / qps * penalty)`, from
//! its latest report. A weight counts only after the endpoint has reported
//! for `blackoutPeriod` and until no report came for
//! `weightExpirationPeriod`. Endpoints without a usable weight get the mean
//! of the others; with fewer than two usable weights every endpoint weighs
//! the same. The picker is rebuilt with fresh weights every
//! `weightUpdatePeriod`.
//!
//! Reports reach the policy through [`LoadBalancer::load_report`]; the
//! channel feeds it the report in each call's trailers. The config's
//! out-of-band settings (`enableOobLoadReport`, `oobReportingPeriod`) are
//! parsed and kept for when the client has ORCA's out-of-band stream.

use crate::util::later;
use std::any::Any;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use super::BuildContext;
use super::registry::optional;
use super::round_robin::Eager;
use super::{
    EndpointId, EndpointPicker, LbConfig, LoadBalancer, LoadReport, Output, PickArgs, PickResult,
    Picked, PolicyBuilder, Registry, Rng, SubchannelState, Update, config_of, publish_fixed,
};
use crate::Status;
use crate::client::service_config::json::{self, Errors};
use crate::metrics::{
    BACKEND_SERVICE, MetricsScope, WRR_ENDPOINT_WEIGHT_NOT_YET_USABLE, WRR_ENDPOINT_WEIGHT_STALE,
    WRR_ENDPOINT_WEIGHTS, WRR_RR_FALLBACK,
};

pub(super) const NAME: &str = "weighted_round_robin";

const MIN_WEIGHT_UPDATE_PERIOD: Duration = Duration::from_millis(100);

pub(super) struct Builder;

impl PolicyBuilder for Builder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        _registry: &Registry,
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        let duration = |key: &str, default: u64, errors: &mut Errors| {
            optional(config, key, path, errors, json::duration)
                .unwrap_or(Duration::from_secs(default))
        };
        let enable_oob = optional(config, "enableOobLoadReport", path, errors, json::boolean);
        let oob_period = duration("oobReportingPeriod", 10, errors);
        let blackout = duration("blackoutPeriod", 10, errors);
        let expiration = duration("weightExpirationPeriod", 180, errors);
        let update = duration("weightUpdatePeriod", 1, errors);
        let mut penalty = 1.0;
        if let Some(p) = optional(
            config,
            "errorUtilizationPenalty",
            path,
            errors,
            json::number,
        ) {
            if p < 0.0 {
                errors.add(
                    &json::field(path, "errorUtilizationPenalty"),
                    "must not be negative",
                );
                return None;
            }
            penalty = p;
        }
        let metric_names = if custom_metrics_enabled() {
            metric_names(config, path, errors)?
        } else {
            Rc::new([])
        };
        Some(Rc::new(Config {
            oob_reporting_period: enable_oob.unwrap_or(false).then_some(oob_period),
            metric_names,
            blackout_period: blackout,
            weight_expiration_period: expiration,
            weight_update_period: update.max(MIN_WEIGHT_UPDATE_PERIOD),
            error_utilization_penalty: penalty,
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    /// When set, reports should also come from an out-of-band stream to
    /// each endpoint, with this period. Not used yet.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) oob_reporting_period: Option<Duration>,
    pub(super) blackout_period: Duration,
    pub(super) weight_expiration_period: Duration,
    /// At least 100ms.
    pub(super) weight_update_period: Duration,
    pub(super) error_utilization_penalty: f64,
    /// The load report metrics whose largest is the utilization (gRFC
    /// A114); empty for gRFC A58's choice.
    pub(super) metric_names: Rc<[Box<str>]>,
}

/// The environment variable that turns gRFC A114's
/// `metricNamesForComputingUtilization` on.
const CUSTOM_METRICS_ENV: &str = "GRPC_EXPERIMENTAL_WRR_CUSTOM_METRICS";

/// Whether `metricNamesForComputingUtilization` is read: when
/// [`CUSTOM_METRICS_ENV`] says so ([`experiment_enabled`]; off by default).
fn custom_metrics_enabled() -> bool {
    experiment_enabled(std::env::var(CUSTOM_METRICS_ENV).ok().as_deref(), false)
}

/// The value of an experiment's environment variable, read as gRPC C++
/// does: unset gives `default`; `true`, `yes` or `1` turn it on and `false`,
/// `no` or `0` off, whatever their case; anything else is off.
fn experiment_enabled(value: Option<&str>, default: bool) -> bool {
    let Some(value) = value else {
        return default;
    };
    ["true", "yes", "1"]
        .iter()
        .any(|on| value.eq_ignore_ascii_case(on))
}

/// `metricNamesForComputingUtilization`: a list of strings.
fn metric_names(
    config: &Map<String, Value>,
    path: &str,
    errors: &mut Errors,
) -> Option<Rc<[Box<str>]>> {
    let key = "metricNamesForComputingUtilization";
    let Some(value) = json::get(config, key) else {
        return Some(Rc::new([]));
    };
    let path = json::field(path, key);
    let mut names = Vec::new();
    for (i, name) in json::array(value, &path, errors)?.iter().enumerate() {
        names.push(json::string(name, &format!("{path}[{i}]"), errors)?.into());
    }
    Some(names.into())
}

/// The utilization of `report` (gRFC A114): the largest positive value of
/// the metrics `names` that it has, or else gRFC A58's:
/// `application_utilization` when above 0, else `cpu_utilization`.
fn utilization(report: &LoadReport, names: &[Box<str>]) -> f64 {
    let lookup =
        |map: &[(Box<str>, f64)], key: &str| map.iter().find(|(k, _)| &**k == key).map(|(_, v)| *v);
    let mut max: Option<f64> = None;
    for name in names {
        let value = match name.split_once('.') {
            Some(("named_metrics", key)) => lookup(&report.named_metrics, key),
            Some(("utilization", key)) => lookup(&report.utilization, key),
            Some(_) => None,
            None => match &**name {
                "application_utilization" => Some(report.application_utilization),
                "cpu_utilization" => Some(report.cpu_utilization),
                "mem_utilization" => Some(report.mem_utilization),
                _ => None,
            },
        };
        // Not NaN, and above 0 (0 is unset).
        if let Some(value) = value.filter(|v| *v > 0.0) {
            max = Some(max.map_or(value, |m| m.max(value)));
        }
    }
    max.unwrap_or(if report.application_utilization > 0.0 {
        report.application_utilization
    } else {
        report.cpu_utilization
    })
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(WeightedRoundRobin {
            config: self.clone(),
            eager: Eager::default(),
            weights: HashMap::new(),
            next_update: None,
            rng: Rng::new(ctx.seed()),
            metrics: ctx.metrics().clone(),
            locality: Rc::from(ctx.locality().unwrap_or_default()),
            backend_service: Rc::from(ctx.label(BACKEND_SERVICE).unwrap_or_default()),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// What the reports of one endpoint say.
#[derive(Debug, Default, Clone)]
struct Weight {
    weight: f64,
    /// When the current run of reports began; reset when the endpoint
    /// reconnects or its weight expires.
    non_empty_since: Option<Instant>,
    last_updated: Option<Instant>,
}

/// Where an endpoint's weight stands at a scheduler update.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Usable {
    /// Usable: this weight.
    Yes(f64),
    /// No report yet, or still in the blackout period.
    NotYet,
    /// The latest report is older than the expiration period.
    Stale,
}

impl Weight {
    /// The weight to schedule with now, if usable.
    fn current(&mut self, now: Instant, config: &Config) -> Usable {
        let Some(last) = self.last_updated else {
            return Usable::NotYet;
        };
        if now.saturating_duration_since(last) >= config.weight_expiration_period {
            self.non_empty_since = None;
            return Usable::Stale;
        }
        match self.non_empty_since {
            Some(since)
                if config.blackout_period.is_zero()
                    || now.saturating_duration_since(since) >= config.blackout_period =>
            {
                Usable::Yes(self.weight)
            }
            _ => Usable::NotYet,
        }
    }
}

struct WeightedRoundRobin {
    config: Config,
    eager: Eager,
    weights: HashMap<EndpointId, Weight>,
    /// When the picker is next rebuilt with fresh weights, while ready.
    next_update: Option<Instant>,
    rng: Rng,
    metrics: MetricsScope,
    /// The `grpc.lb.locality` label of its metrics: its locality, or empty.
    locality: Rc<str>,
    /// The `grpc.lb.backend_service` label of its metrics (gRFC A89), or
    /// empty.
    backend_service: Rc<str>,
}

impl WeightedRoundRobin {
    /// Builds a new scheduler (a picker) with the current weights: a
    /// scheduler update, as gRFC A78's metrics count them.
    fn publish(&mut self, now: Instant, out: &mut Output) {
        let state = self.eager.endpoints.aggregate();
        if !state.is_ready() {
            self.next_update = None;
            return publish_fixed(state, out);
        }
        let mut ready = Vec::new();
        let mut weights = Vec::new();
        let (mut not_yet_usable, mut stale) = (0, 0);
        for t in self.eager.endpoints.ready() {
            let id = t.endpoint.id;
            ready.push(id);
            let weight = match self
                .weights
                .entry(id)
                .or_default()
                .current(now, &self.config)
            {
                Usable::Yes(weight) => weight,
                Usable::NotYet => {
                    not_yet_usable += 1;
                    0.0
                }
                Usable::Stale => {
                    stale += 1;
                    0.0
                }
            };
            weights.push(weight);
        }
        let usable: Vec<f64> = weights.iter().copied().filter(|w| *w > 0.0).collect();
        self.record(&weights, usable.len() < 2, not_yet_usable, stale);
        if usable.len() < 2 {
            weights.fill(1.0);
        } else {
            let mean = usable.iter().sum::<f64>() / usable.len() as f64;
            for w in &mut weights {
                if *w <= 0.0 {
                    *w = mean;
                }
            }
        }
        let picker = Edf::new(ready, &weights, &mut self.rng);
        out.publish(SubchannelState::Ready, Rc::new(picker));
        self.next_update = Some(later(now, self.config.weight_update_period));
    }

    /// Records a scheduler update's metrics (gRFC A78): each endpoint's
    /// weight (0 when unusable), the endpoints without a usable weight, and
    /// whether it fell back to round_robin.
    fn record(&self, weights: &[f64], fallback: bool, not_yet_usable: u64, stale: u64) {
        if !self.metrics.is_enabled() {
            return;
        }
        let locality = [&*self.locality, &*self.backend_service];
        let metrics = &self.metrics;
        if fallback {
            metrics.add_counter(&WRR_RR_FALLBACK, 1, &[], &locality);
        }
        if not_yet_usable > 0 {
            metrics.add_counter(
                &WRR_ENDPOINT_WEIGHT_NOT_YET_USABLE,
                not_yet_usable,
                &[],
                &locality,
            );
        }
        if stale > 0 {
            metrics.add_counter(&WRR_ENDPOINT_WEIGHT_STALE, stale, &[], &locality);
        }
        for weight in weights {
            metrics.record_histogram(&WRR_ENDPOINT_WEIGHTS, *weight, &[], &locality);
        }
    }
}

impl LoadBalancer for WeightedRoundRobin {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        self.config = config_of(&*update.config, NAME)?;
        self.eager.update(update.endpoints, out)?;
        let endpoints = &self.eager.endpoints;
        self.weights.retain(|id, _| endpoints.get(*id).is_some());
        self.publish(now, out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        let Some(change) = self.eager.endpoint_state(id, state, out) else {
            return;
        };
        if state.is_ready() && !change.was_ready {
            // Reconnected: its weight goes through the blackout again.
            if let Some(w) = self.weights.get_mut(&id) {
                w.non_empty_since = None;
            }
        }
        self.publish(now, out);
    }

    fn load_report(
        &mut self,
        id: EndpointId,
        report: &LoadReport,
        now: Instant,
        _out: &mut Output,
    ) {
        if self.eager.endpoints.get(id).is_none() {
            return;
        }
        let utilization = utilization(report, &self.config.metric_names);
        if report.qps <= 0.0 || utilization <= 0.0 {
            return;
        }
        let penalty = report.eps / report.qps * self.config.error_utilization_penalty;
        let w = self.weights.entry(id).or_default();
        w.weight = report.qps / (utilization + penalty);
        w.non_empty_since.get_or_insert(now);
        w.last_updated = Some(now);
        // The new weight is used from the next scheduled update.
    }

    fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
        self.eager.exit_idle(out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        if self.next_update.is_some_and(|at| at <= now) {
            self.publish(now, out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.next_update
    }
}

/// An entry of the EDF queue: the endpoint at `index` is due at `deadline`.
#[derive(Debug, Clone, Copy)]
struct Due {
    deadline: f64,
    index: usize,
}

impl PartialEq for Due {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Due {}

impl PartialOrd for Due {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Due {
    /// Reversed, so the max-heap pops the earliest deadline, then the
    /// lowest index.
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .deadline
            .total_cmp(&self.deadline)
            .then(other.index.cmp(&self.index))
    }
}

/// Earliest deadline first: each endpoint is due every `1 / weight`, from a
/// random start within its first period; a pick takes the endpoint due
/// first and moves its deadline on.
struct Edf {
    ready: Vec<EndpointId>,
    /// `1 / weight` per endpoint.
    periods: Vec<f64>,
    queue: RefCell<BinaryHeap<Due>>,
}

impl Edf {
    fn new(ready: Vec<EndpointId>, weights: &[f64], rng: &mut Rng) -> Self {
        let periods: Vec<f64> = weights.iter().map(|w| 1.0 / w).collect();
        let queue = periods
            .iter()
            .enumerate()
            .map(|(index, period)| Due {
                deadline: rng.unit() * period,
                index,
            })
            .collect();
        Edf {
            ready,
            periods,
            queue: RefCell::new(queue),
        }
    }
}

impl EndpointPicker for Edf {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        let mut queue = self.queue.borrow_mut();
        let mut due = queue.pop().expect("a ready endpoint");
        let endpoint = self.ready[due.index];
        due.deadline += self.periods[due.index];
        queue.push(due);
        PickResult::Ready(Picked::new(endpoint))
    }
}

#[cfg(test)]
mod tests;
