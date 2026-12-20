//! least_request (gRFC A48): a connection to every endpoint; each call
//! samples `choiceCount` ready endpoints at random and takes the one with
//! the fewest calls in flight.

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use serde_json::{Map, Value};

use super::BuildContext;
use super::registry::optional;
use super::round_robin::Eager;
use super::{
    CallCounter, EndpointId, EndpointPicker, LbConfig, LoadBalancer, Output, PickArgs, PickResult,
    PickRng, Picked, PolicyBuilder, Registry, Rng, SubchannelState, Update, config_of,
    publish_fixed,
};
use crate::Status;
use crate::client::service_config::json::{self, Errors};

pub(super) const NAME: &str = "least_request_experimental";

/// `choiceCount` when the config leaves it out.
const DEFAULT_CHOICE_COUNT: u32 = 2;
/// Larger `choiceCount`s are lowered to this.
const MAX_CHOICE_COUNT: u32 = 10;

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
        let mut choice_count = DEFAULT_CHOICE_COUNT;
        if let Some(n) = optional(config, "choiceCount", path, errors, json::unsigned) {
            if n < 2 {
                errors.add(&json::field(path, "choiceCount"), "must be at least 2");
                return None;
            }
            choice_count = n.min(u64::from(MAX_CHOICE_COUNT)) as u32;
        }
        Some(Rc::new(Config { choice_count }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    /// How many endpoints each pick samples, 2 to 10.
    pub(super) choice_count: u32,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(LeastRequest {
            eager: Eager::default(),
            choice_count: self.choice_count,
            rng: Rng::new(ctx.seed()),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct LeastRequest {
    eager: Eager,
    choice_count: u32,
    rng: Rng,
}

impl LeastRequest {
    fn publish(&mut self, out: &mut Output) {
        let state = self.eager.endpoints.aggregate();
        if !state.is_ready() {
            return publish_fixed(state, out);
        }
        let ready = self
            .eager
            .endpoints
            .ready()
            .map(|t| (t.endpoint.id, t.counter.clone()))
            .collect();
        out.publish(
            SubchannelState::Ready,
            Rc::new(LeastPicker {
                ready,
                choice_count: self.choice_count,
                rng: PickRng::new(self.rng.next_u64()),
            }),
        );
    }
}

impl LoadBalancer for LeastRequest {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        self.choice_count = config.choice_count;
        self.eager.update(update.endpoints, out)?;
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _now: Instant,
        out: &mut Output,
    ) {
        if self.eager.endpoint_state(id, state, out).is_some() {
            self.publish(out);
        }
    }

    fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
        self.eager.exit_idle(out);
    }
}

/// Picks the least loaded of `choice_count` random ready endpoints. The
/// counters belong to the endpoints, so loads carry over to the next picker.
struct LeastPicker {
    ready: Vec<(EndpointId, Rc<CallCounter>)>,
    choice_count: u32,
    rng: PickRng,
}

impl EndpointPicker for LeastPicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        let n = self.ready.len() as u64;
        let mut best = &self.ready[self.rng.below(n) as usize];
        for _ in 1..self.choice_count {
            let candidate = &self.ready[self.rng.below(n) as usize];
            if candidate.1.outstanding() < best.1.outstanding() {
                best = candidate;
            }
        }
        let mut picked = Picked::new(best.0);
        picked.tracker.track(best.1.clone());
        PickResult::Ready(picked)
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Harness, S, config, config_errors, endpoints, failure};
    use super::*;

    const LR: &str = r#"[{"least_request_experimental": {}}]"#;

    fn choice_count(json: &str) -> u32 {
        config(json)
            .as_any()
            .downcast_ref::<Config>()
            .unwrap()
            .choice_count
    }

    #[test]
    fn config_defaults_caps_and_rejects() {
        assert_eq!(choice_count(LR), 2);
        assert_eq!(
            choice_count(r#"[{"least_request_experimental": {"choiceCount": 5}}]"#),
            5
        );
        assert_eq!(
            choice_count(r#"[{"least_request_experimental": {"choiceCount": 25}}]"#),
            10
        );
        assert_eq!(
            config_errors(r#"[{"least_request_experimental": {"choiceCount": 1}}]"#),
            [(
                "loadBalancingConfig[0].least_request_experimental.choiceCount".to_owned(),
                "must be at least 2".to_owned()
            )]
        );
    }

    #[test]
    fn picks_the_endpoint_with_fewest_calls_in_flight() {
        // With as many choices as endpoints, nearly every pick sees all.
        let mut h = Harness::new(r#"[{"least_request_experimental": {"choiceCount": 10}}]"#);
        h.update(endpoints([1, 2, 3])).unwrap();
        h.ready([1, 2, 3]);
        let mut open = Vec::new();
        for _ in 0..30 {
            match h.pick() {
                PickResult::Ready(p) => open.push(p),
                other => panic!("{other:?}"),
            }
        }
        let mut per = [0; 4];
        for p in &open {
            per[p.endpoint as usize] += 1;
        }
        assert!(per[1..].iter().all(|&n| (9..=11).contains(&n)), "{per:?}");
        // End every call of endpoint 2: the next picks go there.
        open.retain(|p| p.endpoint != 2);
        let mut next = Vec::new();
        for _ in 0..5 {
            match h.pick() {
                PickResult::Ready(p) => next.push(p),
                other => panic!("{other:?}"),
            }
        }
        assert!(next.iter().all(|p| p.endpoint == 2));
    }

    #[test]
    fn finished_calls_free_their_endpoint() {
        let mut h = Harness::new(r#"[{"least_request_experimental": {"choiceCount": 10}}]"#);
        h.update(endpoints([1, 2])).unwrap();
        h.ready([1, 2]);
        let first = match h.pick() {
            PickResult::Ready(p) => p,
            other => panic!("{other:?}"),
        };
        let held = first.endpoint;
        // Picks go to the other endpoint while the first call is open.
        for _ in 0..5 {
            let PickResult::Ready(p) = h.pick() else {
                panic!()
            };
            assert_ne!(p.endpoint, held);
            p.tracker.finish(true);
        }
        first.tracker.finish(true);
        // Loads carry over to a new picker.
        h.set(1, SubchannelState::Ready);
        let PickResult::Ready(a) = h.pick() else {
            panic!()
        };
        let PickResult::Ready(b) = h.pick() else {
            panic!()
        };
        assert_ne!(a.endpoint, b.endpoint);
    }

    #[test]
    fn two_choices_balance_load() {
        let mut h = Harness::new(LR);
        h.update(endpoints(1..=4)).unwrap();
        h.ready(1..=4);
        let mut open = Vec::new();
        for _ in 0..400 {
            let PickResult::Ready(p) = h.pick() else {
                panic!()
            };
            open.push(p);
        }
        let mut per = [0; 5];
        for p in &open {
            per[p.endpoint as usize] += 1;
        }
        // Power of two choices keeps every endpoint near 100.
        assert!(per[1..].iter().all(|&n| (90..=110).contains(&n)), "{per:?}");
    }

    #[test]
    fn states_follow_round_robin() {
        let mut h = Harness::new(LR);
        h.update(endpoints([1, 2])).unwrap();
        assert_eq!(h.connects(), [1, 2]);
        h.set(1, failure("x"));
        h.set(2, failure("y"));
        assert_eq!(h.state(), S::Failure("y".into()));
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.picked(), 2);
    }
}
