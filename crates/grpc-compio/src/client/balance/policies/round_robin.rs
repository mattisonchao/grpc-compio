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
mod tests {
    use super::super::testing::{Harness, S, endpoints, failure, kind};
    use super::*;

    const RR: &str = r#"[{"round_robin": {}}]"#;

    #[test]
    fn connects_every_endpoint_and_rotates_over_ready_ones() {
        let mut h = Harness::new(RR);
        h.update(endpoints([1, 2, 3])).unwrap();
        assert_eq!(h.connects(), [1, 2, 3]);
        assert_eq!(h.state(), S::Connecting);
        h.set(1, SubchannelState::Connecting);
        assert_eq!(h.state(), S::Connecting);
        assert_eq!(kind(&h.pick()), "queue");
        h.ready([1, 3]);
        assert_eq!(h.state(), S::Ready);
        let spread = h.spread(100);
        assert_eq!(spread.get(&1), Some(&50));
        assert_eq!(spread.get(&3), Some(&50));
        // In turn: the next two picks differ.
        assert_ne!(h.picked(), h.picked());
    }

    #[test]
    fn reconnects_lost_and_backed_off_endpoints() {
        let mut h = Harness::new(RR);
        h.update(endpoints([1, 2])).unwrap();
        h.connects();
        h.ready([1, 2]);
        h.set(1, SubchannelState::Idle);
        assert_eq!(h.connects(), [1]);
        // A lost connection may mean the server went away.
        assert_eq!(h.resolutions(), 1);
        assert_eq!(h.spread(10).keys().copied().collect::<Vec<_>>(), [2]);
        h.set(2, failure("refused"));
        assert_eq!(h.resolutions(), 1);
        h.set(1, failure("refused"));
        assert_eq!(h.state(), S::Failure("refused".into()));
        // Sticky: reconnecting doesn't leave transient failure.
        h.set(2, SubchannelState::Idle);
        assert_eq!(h.connects(), [2]);
        h.set(2, SubchannelState::Connecting);
        assert_eq!(h.state(), S::Failure("refused".into()));
        assert_eq!(kind(&h.pick()), "fail refused");
        h.ready([2]);
        assert_eq!(h.state(), S::Ready);
    }

    #[test]
    fn no_endpoints_fails_and_asks_to_resolve_again() {
        let mut h = Harness::new(RR);
        assert!(h.update(vec![]).is_err());
        assert_eq!(h.state(), S::Failure(no_endpoints().message().into()));
        assert_eq!(h.resolutions(), 1);
    }

    #[test]
    fn resolver_error_keeps_endpoints() {
        let mut h = Harness::new(RR);
        assert!(h.update_with(Err(Status::unavailable("dns down"))).is_err());
        assert_eq!(h.state(), S::Failure("dns down".into()));
        h.update(endpoints([1])).unwrap();
        h.ready([1]);
        h.update_with(Err(Status::unavailable("dns down"))).unwrap();
        assert_eq!(h.state(), S::Ready);
        assert_eq!(h.picked(), 1);
    }

    #[test]
    fn update_keeps_ready_endpoints_and_drops_removed_ones() {
        let mut h = Harness::new(RR);
        h.update(endpoints([1, 2])).unwrap();
        h.ready([1, 2]);
        h.connects();
        h.update(endpoints([2, 3])).unwrap();
        assert_eq!(h.connects(), [3]);
        assert_eq!(h.spread(4).keys().copied().collect::<Vec<_>>(), [2]);
        // Reports for removed endpoints are ignored.
        h.set(1, failure("gone"));
        assert_eq!(h.resolutions(), 0);
    }
}
