//! pick_first on endpoints: connect with Happy Eyeballs (gRFC A61), and send
//! every call to the first endpoint that works.
//!
//! Each update starts a pass over the endpoints in the resolver's order
//! (shuffled when the config asks, gRFC A62; by weight with
//! `GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING`, gRFC A113), with the address families of
//! their first addresses interleaved (RFC 8305). The pass connects the first
//! endpoint, and the next one each time 250 ms pass or the latest attempt
//! fails, leaving the earlier attempts running ([`Race`]). An endpoint still
//! in backoff from a recent failure counts as tried. The first endpoint to
//! become ready is selected.
//!
//! When every endpoint has failed, the policy reports transient failure and
//! stays there until one connects (gRFC A62), through later updates too.
//! Meanwhile each endpoint reconnects when its backoff ends, and every as
//! many failures as there are endpoints ask the resolver to look again.

use std::any::Any;
use std::rc::Rc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use super::BuildContext;
use super::endpoints::Endpoints;
use super::registry::optional;
use super::{
    EndpointId, EndpointPicker, EndpointState, LbConfig, LoadBalancer, Output, PickArgs,
    PickResult, Picked, PolicyBuilder, Registry, Rng, SubchannelState, Update, config_of,
    no_endpoints, publish_fixed,
};
use crate::Status;
use crate::client::owner::happy_eyeballs::{Family, Next, Race, interleave_by};
use crate::client::service_config::json::{self, Errors};
use crate::metrics::{
    MetricsScope, PICK_FIRST_CONNECTION_ATTEMPTS_FAILED, PICK_FIRST_CONNECTION_ATTEMPTS_SUCCEEDED,
    PICK_FIRST_DISCONNECTIONS,
};

pub(super) const NAME: &str = "pick_first";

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
        let shuffle = optional(config, "shuffleAddressList", path, errors, json::boolean);
        Some(Rc::new(Config {
            shuffle_address_list: shuffle.unwrap_or(false),
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    /// Shuffle the endpoints of each update (gRFC A62), to spread clients.
    shuffle_address_list: bool,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(PickFirst {
            endpoints: Endpoints::default(),
            selected: None,
            pass: None,
            failing: false,
            failures: 0,
            rng: Rng::new(ctx.seed()),
            metrics: ctx.metrics().clone(),
            attempt_delay: ctx.attempt_delay(),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct PickFirst {
    /// In the order a pass tries them.
    endpoints: Endpoints,
    /// The ready endpoint every call takes.
    selected: Option<EndpointId>,
    /// The Happy Eyeballs pass in progress, over `endpoints` by index.
    pass: Option<Race>,
    /// A pass failed and no endpoint has been ready since: the policy is in
    /// transient failure, and each endpoint reconnects when its backoff
    /// ends.
    failing: bool,
    /// Failures while `failing` since the last re-resolution request.
    failures: usize,
    rng: Rng,
    /// Where it records gRFC A78's pick_first metrics.
    metrics: MetricsScope,
    /// How long an attempt of a pass runs alone before the next starts.
    attempt_delay: Duration,
}

impl PickFirst {
    fn select(&mut self, id: EndpointId, out: &mut Output) {
        self.selected = Some(id);
        self.pass = None;
        self.failing = false;
        self.failures = 0;
        out.publish(SubchannelState::Ready, Rc::new(Selected([id])));
    }

    fn start_pass(&mut self, now: Instant, out: &mut Output) {
        if !self.failing {
            publish_fixed(SubchannelState::Connecting, out);
        }
        let mut race = Race::new(self.endpoints.len(), self.attempt_delay);
        let next = race.start(now);
        self.pass = Some(race);
        self.follow(next, now, out);
    }

    /// Carries out what the pass asks: an attempt selects a ready endpoint,
    /// connects an idle one, waits for a connecting one, and moves past
    /// one in backoff.
    fn follow(&mut self, mut next: Next, now: Instant, out: &mut Output) {
        loop {
            let index = match next {
                Next::Attempt(index) => index,
                Next::Wait => return,
                Next::AllFailed => return self.pass_failed(out),
            };
            let t = &self.endpoints.list[index];
            let id = t.endpoint.id;
            match t.raw {
                SubchannelState::Ready => return self.select(id, out),
                SubchannelState::Idle => out.connect(id),
                SubchannelState::Connecting => {}
                SubchannelState::TransientFailure(_) => {
                    let Some(pass) = &mut self.pass else { return };
                    next = pass.failed(index, now);
                    continue;
                }
            }
            return;
        }
    }

    /// Every endpoint failed in the pass: report it, ask the resolver to
    /// look again, and reconnect those whose backoff is already over.
    fn pass_failed(&mut self, out: &mut Output) {
        self.pass = None;
        self.failing = true;
        self.failures = 0;
        let status = self
            .endpoints
            .list
            .iter()
            .rev()
            .find_map(|t| t.failure.clone())
            .unwrap_or_else(no_endpoints);
        publish_fixed(SubchannelState::TransientFailure(status), out);
        out.request_resolution();
        for t in &self.endpoints.list {
            if matches!(t.raw, SubchannelState::Idle) {
                out.connect(t.endpoint.id);
            }
        }
    }
}

impl LoadBalancer for PickFirst {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        let mut list = match update.endpoints {
            Ok(list) => list,
            Err(status) => {
                if self.endpoints.is_empty() {
                    publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
                    return Err(status);
                }
                return Ok(());
            }
        };
        // gRFC A61: shuffle the endpoints, then interleave address families.
        // Each endpoint's subchannel interleaves its own addresses.
        if config.shuffle_address_list {
            shuffle(&mut list, &mut self.rng, weighted_shuffling_enabled());
        }
        let list = interleave_by(list, |e: &EndpointState| {
            e.addresses.first().map(Family::of)
        });
        self.endpoints.set(list);
        if self.endpoints.is_empty() {
            self.selected = None;
            self.pass = None;
            publish_fixed(SubchannelState::TransientFailure(no_endpoints()), out);
            out.request_resolution();
            return Err(no_endpoints());
        }
        if let Some(id) = self.selected
            && self.endpoints.get(id).is_some_and(|t| t.is_ready())
        {
            return Ok(());
        }
        self.selected = None;
        self.start_pass(now, out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        let Some(change) = self.endpoints.report(id, state) else {
            return;
        };
        if self.selected == Some(id) {
            if !state.is_ready() {
                // The connection was lost: idle until a call comes.
                self.metrics
                    .add_counter(&PICK_FIRST_DISCONNECTIONS, 1, &[], &[]);
                self.selected = None;
                publish_fixed(SubchannelState::Idle, out);
                out.request_resolution();
            }
            return;
        }
        if self.selected.is_some() {
            return;
        }
        // Counted as the policy sees its attempts (gRFC A78): of the Happy
        // Eyeballs attempts racing, only the first to connect is a success
        // (the rest are ignored once one is selected); each attempt that
        // fails while none is selected is a failure, in a pass or while
        // failing.
        if state.is_ready() {
            self.metrics
                .add_counter(&PICK_FIRST_CONNECTION_ATTEMPTS_SUCCEEDED, 1, &[], &[]);
            return self.select(id, out);
        }
        if change.failed {
            self.metrics
                .add_counter(&PICK_FIRST_CONNECTION_ATTEMPTS_FAILED, 1, &[], &[]);
        }
        if let Some(pass) = &mut self.pass {
            if change.failed {
                let next = pass.failed(change.index, now);
                self.follow(next, now, out);
            }
            return;
        }
        if self.failing {
            if change.backoff_over {
                out.connect(id);
            }
            if change.failed {
                // A newer failure to report.
                publish_fixed(state.clone(), out);
                self.failures += 1;
                if self.failures >= self.endpoints.len() {
                    self.failures = 0;
                    out.request_resolution();
                }
            }
        }
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        if self.selected.is_none() && self.pass.is_none() && !self.failing {
            self.start_pass(now, out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        if let Some(pass) = &mut self.pass {
            let next = pass.tick(now);
            self.follow(next, now, out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.pass.as_ref().and_then(Race::poll_timeout)
    }
}

/// Every call takes the selected endpoint.
struct Selected([EndpointId; 1]);

impl EndpointPicker for Selected {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(Picked::new(self.0[0]))
    }

    fn ready(&self) -> Option<&[EndpointId]> {
        Some(&self.0)
    }
}

/// gRFC A113's weighted shuffling, behind
/// `GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING` (off by default, as in gRPC C++).
const WEIGHTED_SHUFFLING_ENV: &str = "GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING";

/// Whether weighted shuffling is on. Read as gRPC C++ reads experiment
/// variables: `true`, `yes` or `1` (in any case) turn it on; unset or any
/// other value leaves it off.
fn weighted_shuffling_enabled() -> bool {
    env_flag_on(std::env::var_os(WEIGHTED_SHUFFLING_ENV).as_deref())
}

fn env_flag_on(value: Option<&std::ffi::OsStr>) -> bool {
    value.and_then(|v| v.to_str()).is_some_and(|v| {
        v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("yes") || v == "1"
    })
}

/// Shuffles `list`: uniformly (gRFC A62), or with `weighted` by the
/// endpoints' weights (gRFC A113), as gRPC C++ does it: each endpoint gets
/// the key `E / weight`, with `E` exponentially distributed, and the
/// smallest keys go first (Efraimidis-Spirakis sampling). A weight of 0
/// counts as 1.
fn shuffle(list: &mut Vec<EndpointState>, rng: &mut Rng, weighted: bool) {
    if weighted {
        let mut keyed: Vec<(f64, EndpointState)> = std::mem::take(list)
            .into_iter()
            .map(|e| (-(1.0 - rng.unit()).ln() / f64::from(e.weight.max(1)), e))
            .collect();
        keyed.sort_by(|a, b| a.0.total_cmp(&b.0));
        *list = keyed.into_iter().map(|(_, e)| e).collect();
    } else {
        for i in (1..list.len()).rev() {
            list.swap(i, rng.below(i as u64 + 1) as usize);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::super::testing::{Harness, S, config_errors, endpoint, endpoints, failure, kind};
    use super::*;

    const PF: &str = r#"[{"pick_first": {}}]"#;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    /// Endpoint `n` at `address`.
    fn at(n: EndpointId, address: &str) -> EndpointState {
        EndpointState {
            addresses: Rc::from(vec![address.parse().unwrap()]),
            ..endpoint(n)
        }
    }

    #[test]
    fn tries_endpoints_in_order() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2, 3])).unwrap();
        assert_eq!(h.connects(), [1]);
        assert_eq!(h.state(), S::Connecting);
        h.set(1, SubchannelState::Connecting);
        h.set(1, failure("one down"));
        assert_eq!(h.connects(), [2]);
        assert_eq!(h.state(), S::Connecting);
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.state(), S::Ready);
        assert_eq!(h.picked(), 2);
    }

    #[test]
    fn the_next_endpoint_starts_after_the_connection_attempt_delay() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2, 3])).unwrap();
        assert_eq!(h.connects(), [1]);
        h.set(1, SubchannelState::Connecting);
        h.advance(ms(249));
        assert!(h.connects().is_empty());
        h.advance(ms(1));
        assert_eq!(h.connects(), [2]);
        h.set(2, SubchannelState::Connecting);
        h.advance(ms(250));
        assert_eq!(h.connects(), [3]);
        // The last endpoint waits for the attempts to end.
        assert_eq!(h.lb.poll_timeout(), None);
        assert_eq!(h.state(), S::Connecting);
        // The earlier attempts kept running: the first ready one wins.
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.picked(), 2);
        h.set(1, SubchannelState::Ready);
        assert_eq!(h.picked(), 2);
    }

    #[test]
    fn the_attempt_delay_comes_from_the_context() {
        let ctx = BuildContext::detached(1).with_attempt_delay(ms(1000));
        let mut h = Harness::with_context(PF, &ctx);
        h.update(endpoints([1, 2])).unwrap();
        assert_eq!(h.connects(), [1]);
        h.set(1, SubchannelState::Connecting);
        h.advance(ms(999));
        assert!(h.connects().is_empty());
        h.advance(ms(1));
        assert_eq!(h.connects(), [2]);
    }

    #[test]
    fn the_pass_ends_once_every_endpoint_failed() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2])).unwrap();
        h.connects();
        h.advance(ms(250));
        assert_eq!(h.connects(), [2]);
        h.set(2, failure("b"));
        // Endpoint 1 is still connecting.
        assert_eq!(h.state(), S::Connecting);
        assert_eq!(h.resolutions(), 0);
        h.set(1, failure("a"));
        assert_eq!(h.state(), S::Failure("b".into()));
        assert_eq!(h.resolutions(), 1);
    }

    #[test]
    fn a_new_pass_skips_endpoints_in_backoff_and_waits_on_connecting_ones() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2, 3])).unwrap();
        h.set(1, failure("a"));
        h.set(2, failure("b"));
        h.set(3, failure("c"));
        assert_eq!(h.state(), S::Failure("c".into()));
        h.connects();
        h.set(2, SubchannelState::Idle);
        h.set(2, SubchannelState::Connecting);
        h.set(3, SubchannelState::Idle);
        h.connects();
        // A new list: 1 is in backoff, so 2 (connecting) is the attempt.
        h.update(endpoints([1, 2, 3])).unwrap();
        assert!(h.connects().is_empty());
        // Sticky failure: still failing during the new pass.
        assert_eq!(h.state(), S::Failure("c".into()));
        h.advance(ms(250));
        assert_eq!(h.connects(), [3]);
        h.set(3, SubchannelState::Ready);
        assert_eq!(h.picked(), 3);
    }

    #[test]
    fn address_families_interleave_across_endpoints() {
        let mut h = Harness::new(PF);
        h.update(vec![
            at(1, "[::1]:443"),
            at(2, "[::2]:443"),
            at(3, "10.0.0.3:443"),
            at(4, "10.0.0.4:443"),
        ])
        .unwrap();
        let mut order = h.connects();
        for _ in 0..3 {
            h.advance(ms(250));
            order.extend(h.connects());
        }
        assert_eq!(order, [1, 3, 2, 4]);
    }

    #[test]
    fn all_failing_retries_each_after_backoff() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2])).unwrap();
        h.connects();
        h.set(1, failure("a"));
        h.set(2, failure("b"));
        assert_eq!(h.state(), S::Failure("b".into()));
        assert_eq!(h.resolutions(), 1);
        assert_eq!(kind(&h.pick()), "fail b");
        h.connects();
        h.set(1, SubchannelState::Idle);
        assert_eq!(h.connects(), [1]);
        h.set(1, SubchannelState::Connecting);
        assert_eq!(h.state(), S::Failure("b".into()));
        h.set(1, SubchannelState::Ready);
        assert_eq!(h.picked(), 1);
    }

    #[test]
    fn while_failing_each_round_of_failures_asks_to_resolve() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2])).unwrap();
        h.set(1, failure("a"));
        h.set(2, failure("b"));
        assert_eq!(h.resolutions(), 1);
        h.set(1, SubchannelState::Idle);
        h.set(1, failure("a2"));
        assert_eq!(h.state(), S::Failure("a2".into()));
        assert_eq!(h.resolutions(), 0);
        h.set(1, SubchannelState::Idle);
        h.set(1, failure("a3"));
        assert_eq!(h.resolutions(), 1);
    }

    #[test]
    fn failure_sticks_through_a_new_list_until_ready() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1])).unwrap();
        h.set(1, failure("a"));
        h.connects();
        h.update(endpoints([2])).unwrap();
        assert_eq!(h.connects(), [2]);
        assert_eq!(h.state(), S::Failure("a".into()));
        h.set(2, SubchannelState::Connecting);
        assert_eq!(h.state(), S::Failure("a".into()));
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.state(), S::Ready);
    }

    #[test]
    fn lost_connection_goes_idle_until_a_call() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2])).unwrap();
        h.connects();
        h.set(1, SubchannelState::Ready);
        h.set(1, SubchannelState::Idle);
        assert_eq!(h.state(), S::Idle);
        assert_eq!(kind(&h.pick()), "exit idle");
        assert_eq!(h.resolutions(), 1);
        h.exit_idle();
        assert_eq!(h.connects(), [1]);
        assert_eq!(h.state(), S::Connecting);
    }

    #[test]
    fn update_keeps_a_selected_endpoint_that_stays() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2])).unwrap();
        h.connects();
        h.set(1, SubchannelState::Ready);
        h.update(endpoints([3, 1])).unwrap();
        assert!(h.connects().is_empty());
        assert_eq!(h.picked(), 1);
        h.update(endpoints([3])).unwrap();
        assert_eq!(h.connects(), [3]);
        assert_eq!(h.state(), S::Connecting);
    }

    #[test]
    fn records_attempts_and_disconnections() {
        use std::sync::Arc;

        use crate::metrics::{MetricsScope, TestRecorder};

        let recorder = Arc::new(TestRecorder::default());
        let ctx = BuildContext::detached(1)
            .with_metrics(MetricsScope::new(recorder.clone(), "dns:///svc:443"));
        let mut h = Harness::with_context(PF, &ctx);
        let [succeeded, failed, lost] = [
            "grpc.lb.pick_first.connection_attempts_succeeded",
            "grpc.lb.pick_first.connection_attempts_failed",
            "grpc.lb.pick_first.disconnections",
        ];
        h.update(endpoints([1, 2, 3])).unwrap();
        h.set(1, SubchannelState::Connecting);
        h.set(1, failure("one down"));
        assert_eq!(recorder.sum(failed), 1.0);
        // Happy Eyeballs: 2 and 3 race; only the first to connect counts.
        h.set(2, SubchannelState::Connecting);
        h.advance(ms(250));
        h.set(3, SubchannelState::Connecting);
        h.set(3, SubchannelState::Ready);
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.picked(), 3);
        assert_eq!(recorder.sum(succeeded), 1.0);
        assert_eq!(recorder.sum(lost), 0.0);
        // An endpoint failing while another is selected isn't an attempt.
        h.set(1, SubchannelState::Idle);
        h.set(1, failure("again"));
        assert_eq!(recorder.sum(failed), 1.0);
        h.set(3, SubchannelState::Idle);
        assert_eq!(recorder.sum(lost), 1.0);
        // The next call reconnects: endpoint 2 is ready already, selected
        // without a new attempt.
        h.exit_idle();
        assert_eq!(recorder.sum(succeeded), 1.0);
        let records = recorder.take();
        assert!(records.iter().all(|r| r.labels == ["dns:///svc:443"]));
        assert!(records.iter().all(|r| r.optional_labels.is_empty()));
    }

    #[test]
    fn shuffles_when_asked() {
        let mut firsts = std::collections::BTreeSet::new();
        for seed in 0..20 {
            let config =
                super::super::testing::config(r#"[{"pick_first": {"shuffleAddressList": true}}]"#);
            let mut lb = config.build(&BuildContext::detached(seed));
            let mut out = Output::default();
            lb.update(
                Update::new(Ok(endpoints(1..=5)), config),
                Instant::now(),
                &mut out,
            )
            .unwrap();
            firsts.insert(out.connect[0]);
        }
        assert!(firsts.len() > 1);
        assert_eq!(
            config_errors(r#"[{"pick_first": {"shuffleAddressList": 1}}]"#)[0].0,
            "loadBalancingConfig[0].pick_first.shuffleAddressList"
        );
    }

    fn weighted(weights: &[u32]) -> Vec<EndpointState> {
        weights
            .iter()
            .enumerate()
            .map(|(i, w)| EndpointState {
                weight: *w,
                ..endpoint(i as EndpointId + 1)
            })
            .collect()
    }

    /// How often each endpoint comes first over many shuffles.
    fn firsts(weights: &[u32], is_weighted: bool) -> Vec<u32> {
        let mut counts = vec![0; weights.len()];
        let mut rng = Rng::new(7);
        for _ in 0..8000 {
            let mut list = weighted(weights);
            shuffle(&mut list, &mut rng, is_weighted);
            assert_eq!(list.len(), weights.len());
            counts[list[0].id as usize - 1] += 1;
        }
        counts
    }

    // gRFC A113: endpoint i comes first with probability weight_i / total.
    #[test]
    fn weighted_shuffling_follows_the_weights() {
        let c = firsts(&[1, 3], true);
        assert!((5600..6400).contains(&c[1]), "{c:?}");
        // A weight of 0 counts as 1.
        let c = firsts(&[0, 1], true);
        assert!((3600..4400).contains(&c[0]), "{c:?}");
        // Unweighted, the weights don't matter.
        let c = firsts(&[1, 3], false);
        assert!((3600..4400).contains(&c[1]), "{c:?}");
        // Every endpoint stays, once.
        let mut list = weighted(&[5, 1, 2, 9]);
        shuffle(&mut list, &mut Rng::new(1), true);
        let mut ids: Vec<_> = list.iter().map(|e| e.id).collect();
        ids.sort();
        assert_eq!(ids, [1, 2, 3, 4]);
    }

    #[test]
    fn the_weighted_shuffling_variable_is_read_as_cpp_reads_it() {
        use std::ffi::OsStr;
        let on = |v: &str| env_flag_on(Some(OsStr::new(v)));
        assert!(on("true") && on("TRUE") && on("Yes") && on("1"));
        assert!(!on("false") && !on("no") && !on("0") && !on("on") && !on(""));
        assert!(!env_flag_on(None));
        // Unset in tests.
        assert!(!weighted_shuffling_enabled());
    }
}
