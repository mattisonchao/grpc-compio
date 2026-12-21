//! round_robin on endpoints: a connection to every endpoint, and calls take
//! the ready ones in turn.
//!
//! Its endpoint handling ([`Eager`]) is shared with least_request and
//! weighted_round_robin, which differ only in their pickers.

use std::any::Any;
use std::cell::Cell;
use std::rc::Rc;
use std::time::Instant;

use serde_json::{Map, Value};

use super::BuildContext;
use super::endpoints::{Change, Endpoints};
use super::{
    EndpointId, EndpointPicker, EndpointState, LbConfig, LoadBalancer, Output, PickArgs,
    PickResult, Picked, PolicyBuilder, Registry, Rng, SubchannelState, Update, config_of,
    no_endpoints, publish_fixed,
};
use crate::Status;
use crate::client::service_config::json::Errors;

pub(super) const NAME: &str = "round_robin";

pub(super) struct Builder;

impl PolicyBuilder for Builder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(Config))
    }
}

/// round_robin has no settings.
#[derive(Debug, Clone)]
pub(super) struct Config;

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(RoundRobin {
            eager: Eager::default(),
            rng: Rng::new(ctx.seed()),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Endpoints that are all kept connected: idle ones are connected at once,
/// and failed ones again when their backoff ends.
#[derive(Debug, Default)]
pub(super) struct Eager {
    pub(super) endpoints: Endpoints,
}

impl Eager {
    /// Takes the endpoints of an update. Fails, after publishing the
    /// failure, when there are none to use. A resolver error keeps the
    /// endpoints there are.
    pub(super) fn update(
        &mut self,
        endpoints: Result<Vec<EndpointState>, Status>,
        out: &mut Output,
    ) -> Result<(), Status> {
        match endpoints {
            Ok(list) if list.is_empty() => {
                self.endpoints.set(list);
                publish_fixed(SubchannelState::TransientFailure(no_endpoints()), out);
                out.request_resolution();
                return Err(no_endpoints());
            }
            Ok(list) => {
                self.endpoints.set(list);
            }
            Err(status) => {
                if self.endpoints.is_empty() {
                    publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
                    return Err(status);
                }
            }
        }
        self.connect_idle(out);
        Ok(())
    }

    /// Connects every idle endpoint. Each counts as connecting from now,
    /// as the subchannel will report.
    fn connect_idle(&mut self, out: &mut Output) {
        for t in &mut self.endpoints.list {
            if matches!(t.raw, SubchannelState::Idle) {
                out.connect(t.endpoint.id);
                t.raw = SubchannelState::Connecting;
            }
        }
    }

    /// Records a state report: reconnects an endpoint that went idle, and
    /// asks to re-resolve when one fails.
    pub(super) fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        out: &mut Output,
    ) -> Option<Change> {
        let change = self.endpoints.report(id, state)?;
        if matches!(state, SubchannelState::Idle) {
            out.connect(id);
            self.endpoints.list[change.index].raw = SubchannelState::Connecting;
            if change.was_ready {
                // The connection ended: the server may have gone away.
                out.request_resolution();
            }
        }
        if change.failed {
            out.request_resolution();
        }
        Some(change)
    }

    pub(super) fn exit_idle(&mut self, out: &mut Output) {
        self.connect_idle(out);
    }
}

pub(super) struct RoundRobin {
    eager: Eager,
    rng: Rng,
}

impl RoundRobin {
    fn publish(&mut self, out: &mut Output) {
        let state = self.eager.endpoints.aggregate();
        if !state.is_ready() {
            return publish_fixed(state, out);
        }
        let ready: Vec<EndpointId> = self
            .eager
            .endpoints
            .ready()
            .map(|t| t.endpoint.id)
            .collect();
        let start = self.rng.below(ready.len() as u64) as usize;
        out.publish(
            SubchannelState::Ready,
            Rc::new(InTurn {
                ready,
                next: Cell::new(start),
            }),
        );
    }
}

impl LoadBalancer for RoundRobin {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        config_of::<Config>(&*update.config, NAME)?;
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

/// Takes the ready endpoints in turn.
struct InTurn {
    ready: Vec<EndpointId>,
    next: Cell<usize>,
}

impl EndpointPicker for InTurn {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        let i = self.next.get();
        self.next.set(i.wrapping_add(1));
        PickResult::Ready(Picked::new(self.ready[i % self.ready.len()]))
    }

    fn ready(&self) -> Option<&[EndpointId]> {
        Some(&self.ready)
    }
}

#[cfg(test)]
mod tests;
