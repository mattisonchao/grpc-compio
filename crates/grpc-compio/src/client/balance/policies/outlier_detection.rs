//! outlier_detection (gRFC A50): wraps a child policy, counts the outcome of
//! every call per endpoint, and every `interval` ejects endpoints whose
//! success rate is far below the others' or whose failure percentage is too
//! high. The child sees an ejected endpoint as failing until it is let back,
//! after `baseEjectionTime` times the number of times in a row it was
//! ejected (at most `maxEjectionTime`).

use crate::util::later;
use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use super::BuildContext;
use super::graceful_switch::GracefulSwitch;
use super::registry::optional;
use super::{
    CallCounter, EndpointId, EndpointPicker, LbConfig, LoadBalancer, LoadReport, Output, PickArgs,
    PickResult, PickerUpdate, PolicyBuilder, Registry, Rng, SubchannelState, Update, config_of,
    earliest,
};
use crate::Status;
use crate::client::service_config::json::{self, Errors};
use crate::metrics::{
    BACKEND_SERVICE, MetricsScope, OUTLIER_DETECTION_EJECTIONS_ENFORCED,
    OUTLIER_DETECTION_EJECTIONS_UNENFORCED,
};

pub(super) const NAME: &str = "outlier_detection_experimental";

/// The `grpc.lb.outlier_detection.detection_method` label values.
const METHOD_SUCCESS_RATE: &str = "success_rate";
const METHOD_FAILURE_PERCENTAGE: &str = "failure_percentage";

pub(super) struct Builder;

fn percent(value: &Value, path: &str, errors: &mut Errors) -> Option<u32> {
    let n = json::unsigned(value, path, errors)?;
    if n > 100 {
        errors.add(path, "must be at most 100");
        return None;
    }
    Some(n as u32)
}

fn count(value: &Value, path: &str, errors: &mut Errors) -> Option<u64> {
    json::unsigned(value, path, errors)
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
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        let duration = |key: &str, default: u64, errors: &mut Errors| {
            optional(config, key, path, errors, json::duration)
                .unwrap_or(Duration::from_secs(default))
        };
        let interval = duration("interval", 10, errors);
        let base_ejection_time = duration("baseEjectionTime", 30, errors);
        let max_ejection_time = duration("maxEjectionTime", 300, errors).max(base_ejection_time);
        let max_ejection_percent =
            optional(config, "maxEjectionPercent", path, errors, percent).unwrap_or(10);
        let success_rate = optional(config, "successRateEjection", path, errors, |v, p, e| {
            let o = json::object(v, p, e)?;
            Some(SuccessRate {
                stdev_factor: optional(o, "stdevFactor", p, e, count).unwrap_or(1900),
                enforcement_percentage: optional(o, "enforcementPercentage", p, e, percent)
                    .unwrap_or(100),
                minimum_hosts: optional(o, "minimumHosts", p, e, count).unwrap_or(5),
                request_volume: optional(o, "requestVolume", p, e, count).unwrap_or(100),
            })
        });
        let failure_percentage = optional(
            config,
            "failurePercentageEjection",
            path,
            errors,
            |v, p, e| {
                let o = json::object(v, p, e)?;
                Some(FailurePercentage {
                    threshold: optional(o, "threshold", p, e, percent).unwrap_or(85),
                    enforcement_percentage: optional(o, "enforcementPercentage", p, e, percent)
                        .unwrap_or(0),
                    minimum_hosts: optional(o, "minimumHosts", p, e, count).unwrap_or(5),
                    request_volume: optional(o, "requestVolume", p, e, count).unwrap_or(50),
                })
            },
        );
        let child = match json::required(config, "childPolicy", path, errors) {
            Some(list) => registry.parse_list(list, &json::field(path, "childPolicy"), errors),
            None => None,
        }?;
        Some(Rc::new(Config {
            interval,
            base_ejection_time,
            max_ejection_time,
            max_ejection_percent,
            success_rate,
            failure_percentage,
            child,
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct SuccessRate {
    /// Endpoints below `mean - stdev * stdev_factor / 1000` are outliers.
    pub(super) stdev_factor: u64,
    pub(super) enforcement_percentage: u32,
    pub(super) minimum_hosts: u64,
    pub(super) request_volume: u64,
}

#[derive(Debug, Clone)]
pub(super) struct FailurePercentage {
    /// Endpoints whose failure percentage is above this are outliers.
    pub(super) threshold: u32,
    pub(super) enforcement_percentage: u32,
    pub(super) minimum_hosts: u64,
    pub(super) request_volume: u64,
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) interval: Duration,
    pub(super) base_ejection_time: Duration,
    /// At least `base_ejection_time`.
    pub(super) max_ejection_time: Duration,
    pub(super) max_ejection_percent: u32,
    pub(super) success_rate: Option<SuccessRate>,
    pub(super) failure_percentage: Option<FailurePercentage>,
    pub(super) child: Rc<dyn LbConfig>,
}

impl Config {
    fn ejects(&self) -> bool {
        self.success_rate.is_some() || self.failure_percentage.is_some()
    }
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(OutlierDetection {
            config: self.clone(),
            child: GracefulSwitch::new(ctx.with_seed(ctx.seed() ^ 0x5bd1_e995)),
            endpoints: BTreeMap::new(),
            counters: Rc::default(),
            child_state: None,
            timer_start: None,
            next_sweep: None,
            rng: Rng::new(ctx.seed()),
            scratch: Output::default(),
            metrics: ctx.metrics().clone(),
            backend_service: Rc::from(ctx.label(BACKEND_SERVICE).unwrap_or("")),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Debug)]
struct Tracked {
    counter: Rc<CallCounter>,
    /// (succeeded, failed) in the last interval.
    last: (u64, u64),
    /// Set while ejected.
    ejected_at: Option<Instant>,
    /// How many ejections in a row; lowered by one each interval it is not
    /// ejected.
    multiplier: u32,
    /// What its subchannel last reported.
    state: SubchannelState,
}

impl Tracked {
    fn volume(&self) -> u64 {
        self.last.0 + self.last.1
    }
}

struct OutlierDetection {
    config: Config,
    /// The child policy; a change of policy is graceful.
    child: GracefulSwitch,
    endpoints: BTreeMap<EndpointId, Tracked>,
    /// The call counters the picker adds to each call, by endpoint.
    counters: Rc<HashMap<EndpointId, Rc<CallCounter>>>,
    /// The child's last state, to publish wrapped.
    child_state: Option<PickerUpdate>,
    timer_start: Option<Instant>,
    next_sweep: Option<Instant>,
    rng: Rng,
    scratch: Output,
    /// Where ejections are counted (gRFC A91).
    metrics: MetricsScope,
    /// The `grpc.lb.backend_service` optional label of those counts.
    backend_service: Rc<str>,
}

fn ejected_status() -> Status {
    Status::unavailable("endpoint ejected by outlier detection")
}

impl OutlierDetection {
    /// Moves the child's outputs into `out`, and publishes its new state
    /// wrapped.
    fn absorb(&mut self, out: &mut Output) {
        if let Some(state) = out.absorb(&mut self.scratch, false) {
            self.child_state = Some(state);
            self.publish(out);
        }
    }

    fn publish(&self, out: &mut Output) {
        let Some(child) = &self.child_state else {
            return;
        };
        let picker = Rc::new(CountingPicker {
            child: child.picker.clone(),
            counters: self.config.ejects().then(|| self.counters.clone()),
        });
        out.publish(child.state.clone(), picker);
    }

    fn tell_child(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.child.endpoint_state(id, state, now, &mut self.scratch);
        self.absorb(out);
    }

    fn eject(&mut self, id: EndpointId, now: Instant, out: &mut Output) {
        let t = self.endpoints.get_mut(&id).expect("a tracked endpoint");
        t.ejected_at = Some(now);
        t.multiplier += 1;
        self.tell_child(
            id,
            &SubchannelState::TransientFailure(ejected_status()),
            now,
            out,
        );
    }

    fn uneject(&mut self, id: EndpointId, now: Instant, out: &mut Output) {
        let t = self.endpoints.get_mut(&id).expect("a tracked endpoint");
        t.ejected_at = None;
        let state = t.state.clone();
        self.tell_child(id, &state, now, out);
    }

    fn ejection_full(&self) -> bool {
        let ejected = self
            .endpoints
            .values()
            .filter(|t| t.ejected_at.is_some())
            .count();
        ejected as u64 * 100
            >= u64::from(self.config.max_ejection_percent) * self.endpoints.len() as u64
    }

    /// The endpoints with at least `volume` calls in the last interval, if
    /// there are at least `minimum_hosts` of them.
    fn candidates(&self, volume: u64, minimum_hosts: u64) -> Vec<EndpointId> {
        let ids: Vec<EndpointId> = self
            .endpoints
            .iter()
            .filter(|(_, t)| t.volume() >= volume.max(1))
            .map(|(id, _)| *id)
            .collect();
        if (ids.len() as u64) < minimum_hosts {
            Vec::new()
        } else {
            ids
        }
    }

    fn success_rate_ejection(&mut self, rule: &SuccessRate, now: Instant, out: &mut Output) {
        let ids = self.candidates(rule.request_volume, rule.minimum_hosts);
        if ids.is_empty() {
            return;
        }
        let rate = |t: &Tracked| t.last.0 as f64 / t.volume() as f64;
        let rates: Vec<f64> = ids.iter().map(|id| rate(&self.endpoints[id])).collect();
        let mean = rates.iter().sum::<f64>() / rates.len() as f64;
        let variance = rates.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / rates.len() as f64;
        let threshold = mean - variance.sqrt() * (rule.stdev_factor as f64 / 1000.0);
        for (id, rate) in ids.into_iter().zip(rates) {
            if rate < threshold && self.endpoints[&id].ejected_at.is_none() {
                self.outlier(
                    id,
                    METHOD_SUCCESS_RATE,
                    rule.enforcement_percentage,
                    now,
                    out,
                );
            }
        }
    }

    /// Ejects outlier `id`, found by `method`, unless too many endpoints
    /// are ejected already or the `enforcement_percentage` roll says no;
    /// counts either way (gRFC A91).
    fn outlier(
        &mut self,
        id: EndpointId,
        method: &str,
        enforcement_percentage: u32,
        now: Instant,
        out: &mut Output,
    ) {
        let unenforced = if self.ejection_full() {
            Some("max_ejection_overflow")
        } else if self.rng.below(100) < u64::from(enforcement_percentage) {
            None
        } else {
            Some("enforcement_percentage")
        };
        let backend_service = [&*self.backend_service];
        match unenforced {
            None => {
                self.metrics.add_counter(
                    &OUTLIER_DETECTION_EJECTIONS_ENFORCED,
                    1,
                    &[method],
                    &backend_service,
                );
                self.eject(id, now, out);
            }
            Some(reason) => self.metrics.add_counter(
                &OUTLIER_DETECTION_EJECTIONS_UNENFORCED,
                1,
                &[method, reason],
                &backend_service,
            ),
        }
    }

    fn failure_percentage_ejection(
        &mut self,
        rule: &FailurePercentage,
        now: Instant,
        out: &mut Output,
    ) {
        for id in self.candidates(rule.request_volume, rule.minimum_hosts) {
            let t = &self.endpoints[&id];
            let failed = 100.0 * t.last.1 as f64 / t.volume() as f64;
            if failed > f64::from(rule.threshold) && t.ejected_at.is_none() {
                self.outlier(
                    id,
                    METHOD_FAILURE_PERCENTAGE,
                    rule.enforcement_percentage,
                    now,
                    out,
                );
            }
        }
    }

    /// The work of each interval.
    fn sweep(&mut self, now: Instant, out: &mut Output) {
        self.timer_start = Some(now);
        self.next_sweep = Some(later(now, self.config.interval));
        for t in self.endpoints.values_mut() {
            t.last = t.counter.take_results();
        }
        if let Some(rule) = self.config.success_rate.clone() {
            self.success_rate_ejection(&rule, now, out);
        }
        if let Some(rule) = self.config.failure_percentage.clone() {
            self.failure_percentage_ejection(&rule, now, out);
        }
        let base = self.config.base_ejection_time;
        let max = self.config.max_ejection_time;
        let ids: Vec<EndpointId> = self.endpoints.keys().copied().collect();
        for id in ids {
            let t = self.endpoints.get_mut(&id).expect("listed");
            match t.ejected_at {
                None => t.multiplier = t.multiplier.saturating_sub(1),
                Some(at) => {
                    let ejection = base.saturating_mul(t.multiplier).min(max);
                    if now >= later(at, ejection) {
                        self.uneject(id, now, out);
                    }
                }
            }
        }
    }
}

impl LoadBalancer for OutlierDetection {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        self.config = config_of(&*update.config, NAME)?;
        if let Ok(list) = &update.endpoints {
            let mut old = std::mem::take(&mut self.endpoints);
            for endpoint in list {
                let t = old.remove(&endpoint.id).unwrap_or_else(|| Tracked {
                    counter: Rc::default(),
                    last: (0, 0),
                    ejected_at: None,
                    multiplier: 0,
                    state: SubchannelState::Idle,
                });
                self.endpoints.insert(endpoint.id, t);
            }
            self.counters = Rc::new(
                self.endpoints
                    .iter()
                    .map(|(id, t)| (*id, t.counter.clone()))
                    .collect(),
            );
        }
        if self.config.ejects() {
            let start = *self.timer_start.get_or_insert(now);
            self.next_sweep = Some(later(start, self.config.interval).max(now));
        } else {
            self.timer_start = None;
            self.next_sweep = None;
        }
        // The child hears the endpoint states through its graceful switch,
        // which passes them on to a new policy.
        let result = self.child.update(
            Update {
                endpoints: update.endpoints,
                config: self.config.child.clone(),
                attributes: update.attributes,
            },
            now,
            &mut self.scratch,
        );
        if !self.config.ejects() {
            let ejected: Vec<EndpointId> = self
                .endpoints
                .iter()
                .filter(|(_, t)| t.ejected_at.is_some())
                .map(|(id, _)| *id)
                .collect();
            for id in ejected {
                self.uneject(id, now, out);
            }
        }
        self.absorb(out);
        // The counting may have been turned on or off.
        self.publish(out);
        result
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        let Some(t) = self.endpoints.get_mut(&id) else {
            return;
        };
        t.state = state.clone();
        if t.ejected_at.is_none() {
            self.tell_child(id, state, now, out);
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        self.child.load_report(id, report, now, &mut self.scratch);
        self.absorb(out);
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        self.child.exit_idle(now, &mut self.scratch);
        self.absorb(out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        if self.next_sweep.is_some_and(|at| at <= now) {
            self.sweep(now, out);
        }
        if self.child.poll_timeout().is_some_and(|at| at <= now) {
            self.child.timer(now, &mut self.scratch);
            self.absorb(out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        earliest(self.next_sweep, self.child.poll_timeout())
    }
}

/// The child's picker, adding each call to its endpoint's counter.
struct CountingPicker {
    child: Rc<dyn EndpointPicker>,
    /// `None` while no ejection is configured.
    counters: Option<Rc<HashMap<EndpointId, Rc<CallCounter>>>>,
}

impl EndpointPicker for CountingPicker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let mut result = self.child.pick(call);
        if let (PickResult::Ready(picked), Some(counters)) = (&mut result, &self.counters)
            && let Some(counter) = counters.get(&picked.endpoint)
        {
            picked.tracker.track(counter.clone());
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Harness, S, config, config_errors, endpoints};
    use super::*;

    fn parsed(json: &str) -> Config {
        config(json)
            .as_any()
            .downcast_ref::<Config>()
            .unwrap()
            .clone()
    }

    #[test]
    fn config_defaults_and_errors() {
        let c = parsed(
            r#"[{"outlier_detection_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#,
        );
        assert_eq!(c.interval, Duration::from_secs(10));
        assert_eq!(c.base_ejection_time, Duration::from_secs(30));
        assert_eq!(c.max_ejection_time, Duration::from_secs(300));
        assert_eq!(c.max_ejection_percent, 10);
        assert!(c.success_rate.is_none() && c.failure_percentage.is_none());
        assert_eq!(c.child.name(), "round_robin");
        let c = parsed(
            r#"[{"outlier_detection_experimental": {
                "baseEjectionTime": "400s", "maxEjectionTime": "100s",
                "successRateEjection": {}, "failurePercentageEjection": {},
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        assert_eq!(c.max_ejection_time, Duration::from_secs(400));
        let sr = c.success_rate.unwrap();
        assert_eq!(
            (
                sr.stdev_factor,
                sr.enforcement_percentage,
                sr.minimum_hosts,
                sr.request_volume
            ),
            (1900, 100, 5, 100)
        );
        let fp = c.failure_percentage.unwrap();
        assert_eq!(
            (
                fp.threshold,
                fp.enforcement_percentage,
                fp.minimum_hosts,
                fp.request_volume
            ),
            (85, 0, 5, 50)
        );
        let e = config_errors(r#"[{"outlier_detection_experimental": {}}]"#);
        assert_eq!(
            e[0],
            (
                "loadBalancingConfig[0].outlier_detection_experimental.childPolicy".to_owned(),
                "field not present".to_owned()
            )
        );
        let e = config_errors(
            r#"[{"outlier_detection_experimental": {"maxEjectionPercent": 101,
                "failurePercentageEjection": {"threshold": 200},
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        assert_eq!(e.len(), 2);
        assert_eq!(e[1].1, "must be at most 100");
        let e = config_errors(
            r#"[{"outlier_detection_experimental": {"childPolicy": [{"nope": {}}]}}]"#,
        );
        assert_eq!(e[0].1, "no supported load balancing policy");
    }

    const FAILURE_PERCENTAGE: &str = r#"[{"outlier_detection_experimental": {
        "interval": "10s", "baseEjectionTime": "30s", "maxEjectionTime": "300s",
        "maxEjectionPercent": 50,
        "failurePercentageEjection": {"threshold": 50, "enforcementPercentage": 100,
            "minimumHosts": 3, "requestVolume": 10},
        "childPolicy": [{"round_robin": {}}]}}]"#;

    /// Runs `n` calls on each endpoint; calls to `failing` fail.
    fn calls(h: &Harness, n: usize, failing: &[EndpointId]) {
        for _ in 0..n {
            let PickResult::Ready(p) = h.pick() else {
                panic!("no pick")
            };
            let ok = !failing.contains(&p.endpoint);
            p.tracker.finish(ok);
        }
    }

    fn ready(json: &str, n: u64) -> Harness {
        let mut h = Harness::new(json);
        h.update(endpoints(1..=n)).unwrap();
        h.ready(1..=n);
        h
    }

    #[test]
    fn failure_percentage_ejects_and_lets_back_with_growing_time() {
        let mut h = ready(FAILURE_PERCENTAGE, 4);
        calls(&h, 400, &[3]);
        h.advance(Duration::from_secs(10));
        // Endpoint 3 is ejected: the child sees it failing, and calls avoid it.
        assert!(!h.spread(30).contains_key(&3));
        // Not let back after 20s more (30s of ejection not over at t=30)...
        calls(&h, 300, &[]);
        h.advance(Duration::from_secs(20));
        assert!(!h.spread(30).contains_key(&3));
        // ...but at the sweep at t=40.
        h.advance(Duration::from_secs(10));
        assert!(h.spread(30).contains_key(&3));
        // Failing again: the multiplier is still 1 (it drops only in
        // intervals the endpoint isn't ejected), so this ejection is twice
        // the base time.
        calls(&h, 400, &[3]);
        h.advance(Duration::from_secs(10));
        assert!(!h.spread(30).contains_key(&3));
        // Ejected at t=50 with multiplier 2: back at the first sweep at or
        // after t=110.
        h.advance(Duration::from_secs(50));
        assert!(!h.spread(30).contains_key(&3));
        h.advance(Duration::from_secs(10));
        assert!(h.spread(30).contains_key(&3));
    }

    #[test]
    fn needs_minimum_hosts_and_volume() {
        let mut h = ready(FAILURE_PERCENTAGE, 2);
        calls(&h, 400, &[2]);
        h.advance(Duration::from_secs(10));
        // Only two hosts: nothing is ejected.
        assert!(h.spread(10).contains_key(&2));
        let mut h = ready(FAILURE_PERCENTAGE, 4);
        // Too few calls each.
        calls(&h, 20, &[2]);
        h.advance(Duration::from_secs(10));
        assert!(h.spread(10).contains_key(&2));
    }

    #[test]
    fn max_ejection_percent_limits_ejections() {
        let mut h = ready(FAILURE_PERCENTAGE, 4);
        calls(&h, 400, &[1, 2, 3]);
        h.advance(Duration::from_secs(10));
        // 50% of 4: two ejected, the third failing one stays.
        let spread = h.spread(40);
        assert_eq!(spread.len(), 2, "{spread:?}");
        assert!(spread.contains_key(&4));
    }

    #[test]
    fn success_rate_ejects_the_outlier() {
        let json = r#"[{"outlier_detection_experimental": {
            "maxEjectionPercent": 100,
            "successRateEjection": {"stdevFactor": 1000, "minimumHosts": 5, "requestVolume": 10},
            "childPolicy": [{"round_robin": {}}]}}]"#;
        let mut h = ready(json, 5);
        // Endpoint 5 fails one call in two; the others never.
        for i in 0..500 {
            let PickResult::Ready(p) = h.pick() else {
                panic!()
            };
            p.tracker.finish(p.endpoint != 5 || i % 2 == 0);
        }
        h.advance(Duration::from_secs(10));
        let spread = h.spread(40);
        assert!(!spread.contains_key(&5), "{spread:?}");
        assert_eq!(spread.len(), 4);
    }

    #[test]
    fn enforcement_percentage_zero_never_ejects() {
        let json = r#"[{"outlier_detection_experimental": {
            "failurePercentageEjection": {"minimumHosts": 1, "requestVolume": 1},
            "childPolicy": [{"round_robin": {}}]}}]"#;
        let mut h = ready(json, 3);
        calls(&h, 300, &[1]);
        h.advance(Duration::from_secs(10));
        assert_eq!(h.spread(30).len(), 3);
    }

    #[test]
    fn ejected_endpoint_hides_its_state_until_let_back() {
        let mut h = ready(FAILURE_PERCENTAGE, 4);
        calls(&h, 400, &[3]);
        h.connects();
        h.advance(Duration::from_secs(10));
        // The endpoint reconnects while ejected: the child doesn't see it.
        h.set(3, SubchannelState::Idle);
        assert!(h.connects().is_empty());
        h.set(3, SubchannelState::Ready);
        assert!(!h.spread(30).contains_key(&3));
        h.advance(Duration::from_secs(30));
        assert!(h.spread(30).contains_key(&3));
    }

    #[test]
    fn without_ejection_it_only_passes_through() {
        let json =
            r#"[{"outlier_detection_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#;
        let h = ready(json, 2);
        assert_eq!(h.lb.poll_timeout(), None);
        assert_eq!(h.state(), S::Ready);
        let PickResult::Ready(p) = h.pick() else {
            panic!()
        };
        // Not counted.
        assert!(p.tracker.first.is_none());
        // Turning ejection off lets ejected endpoints back at once.
        let mut h = ready(FAILURE_PERCENTAGE, 4);
        calls(&h, 400, &[3]);
        h.advance(Duration::from_secs(10));
        assert!(!h.spread(30).contains_key(&3));
        h.reconfigure(json, endpoints(1..=4)).unwrap();
        assert!(h.spread(40).contains_key(&3));
    }

    #[test]
    fn interval_keeps_its_phase_across_updates() {
        let mut h = ready(FAILURE_PERCENTAGE, 4);
        h.advance(Duration::from_secs(4));
        h.update(endpoints(1..=4)).unwrap();
        assert_eq!(h.lb.poll_timeout(), Some(h.start + Duration::from_secs(10)));
    }

    #[test]
    fn counts_enforced_and_unenforced_ejections() {
        use std::sync::Arc;

        use crate::metrics::{MetricsScope, TestRecorder};

        let [enforced, unenforced] = [
            "grpc.lb.outlier_detection.ejections_enforced",
            "grpc.lb.outlier_detection.ejections_unenforced",
        ];
        let recorder = Arc::new(TestRecorder::default());
        let ctx = BuildContext::detached(42)
            .with_metrics(MetricsScope::new(recorder.clone(), "dns:///svc:443"))
            .with_label(crate::metrics::BACKEND_SERVICE, "cluster-a");
        let start = |json: &str, n: u64| {
            let mut h = Harness::with_context(json, &ctx);
            h.update(endpoints(1..=n)).unwrap();
            h.ready(1..=n);
            h
        };
        // Three outliers, room for two: the third overflows.
        let mut h = start(FAILURE_PERCENTAGE, 4);
        calls(&h, 400, &[1, 2, 3]);
        h.advance(Duration::from_secs(10));
        let records = recorder.take();
        let of = |name: &str| {
            records
                .iter()
                .filter(|r| r.name == name)
                .collect::<Vec<_>>()
        };
        assert_eq!(of(enforced).len(), 2);
        for r in of(enforced) {
            assert_eq!(r.labels, ["dns:///svc:443", "failure_percentage"]);
            assert_eq!(r.optional_labels, ["cluster-a"]);
            assert_eq!(r.value, 1.0);
        }
        let [overflow] = of(unenforced)[..] else {
            panic!("{records:?}")
        };
        assert_eq!(
            overflow.labels,
            [
                "dns:///svc:443",
                "failure_percentage",
                "max_ejection_overflow"
            ]
        );
        // Ejected endpoints get no calls: with two hosts left, under
        // minimumHosts, the next sweep finds no outlier and counts nothing.
        calls(&h, 400, &[1, 2, 3]);
        h.advance(Duration::from_secs(10));
        assert!(recorder.take().is_empty());

        // enforcementPercentage 0: found, never ejected.
        let json = r#"[{"outlier_detection_experimental": {
            "successRateEjection": {"stdevFactor": 1000, "enforcementPercentage": 0,
                "minimumHosts": 5, "requestVolume": 10},
            "childPolicy": [{"round_robin": {}}]}}]"#;
        let mut h = start(json, 5);
        for i in 0..500 {
            let PickResult::Ready(p) = h.pick() else {
                panic!()
            };
            p.tracker.finish(p.endpoint != 5 || i % 2 == 0);
        }
        h.advance(Duration::from_secs(10));
        let records = recorder.take();
        let [r] = &records[..] else {
            panic!("{records:?}")
        };
        assert_eq!(r.name, unenforced);
        assert_eq!(
            r.labels,
            ["dns:///svc:443", "success_rate", "enforcement_percentage"]
        );
    }
}
