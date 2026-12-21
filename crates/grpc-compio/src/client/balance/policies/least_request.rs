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
mod tests;
