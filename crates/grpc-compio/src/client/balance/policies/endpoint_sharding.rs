//! Endpoint sharding: a child policy per endpoint, each given only its own
//! endpoint; calls take the ready children in turn, and each child picks
//! within its endpoint.
//!
//! The states of the children combine as round_robin's: ready if one is,
//! else connecting, else idle, else failing. Children can be made lazy
//! ([`EndpointShardingConfig::new`]), so an endpoint connects only once a call needs it.
//! It has no name in the registry; policies build on it.

use std::any::Any;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Instant;

use super::BuildContext;
use super::children::ChildManager;
use super::{
    EndpointId, EndpointPicker, EndpointState, LbConfig, LoadBalancer, LoadReport, Output,
    PickArgs, PickResult, Rng, SubchannelState, Update, config_of, lazy, no_endpoints,
    publish_fixed,
};
use crate::Status;

pub(super) const NAME: &str = "endpoint_sharding";

/// The config of endpoint sharding: a child of policy `child` per
/// endpoint, taken in turn. It has no registry name; build it in code, as a
/// parent's child or with
/// [`Policy::from_config`](crate::client::lb::Policy::from_config).
#[derive(Debug, Clone)]
pub struct EndpointShardingConfig {
    pub(crate) child: Rc<dyn LbConfig>,
    pub(crate) lazy: bool,
}

impl EndpointShardingConfig {
    /// A child of policy `child` per endpoint; with `lazy`, each child is
    /// built only when a call needs it.
    pub fn new(child: Rc<dyn LbConfig>, lazy: bool) -> Self {
        EndpointShardingConfig { child, lazy }
    }
}

impl LbConfig for EndpointShardingConfig {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        let mut rng = Rng::new(ctx.seed());
        Box::new(EndpointSharding {
            child: self.child_config(),
            children: ChildManager::new(ctx.with_seed(rng.next_u64())),
            names: BTreeSet::new(),
            order: Vec::new(),
            rng,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl EndpointShardingConfig {
    fn child_config(&self) -> Rc<dyn LbConfig> {
        if self.lazy {
            Rc::new(lazy::LazyConfig {
                child: self.child.clone(),
            })
        } else {
            self.child.clone()
        }
    }
}

struct EndpointSharding {
    child: Rc<dyn LbConfig>,
    children: ChildManager,
    names: BTreeSet<Rc<str>>,
    /// Child names in the resolver's order.
    order: Vec<Rc<str>>,
    rng: Rng,
}

fn child_name(id: EndpointId) -> Rc<str> {
    Rc::from(id.to_string())
}

impl EndpointSharding {
    fn publish(&mut self, out: &mut Output) {
        let mut ready = Vec::new();
        let (mut connecting, mut idle) = (false, false);
        let mut failure = None;
        for name in &self.order {
            let Some(child) = self.children.map.get(name) else {
                continue;
            };
            match &child.state.state {
                SubchannelState::Ready => ready.push(child.state.picker.clone()),
                SubchannelState::Connecting => connecting = true,
                SubchannelState::Idle => idle = true,
                SubchannelState::TransientFailure(status) => failure = Some(status.clone()),
            }
        }
        if ready.is_empty() {
            let state = if connecting {
                SubchannelState::Connecting
            } else if idle {
                SubchannelState::Idle
            } else {
                SubchannelState::TransientFailure(failure.unwrap_or_else(no_endpoints))
            };
            return publish_fixed(state, out);
        }
        let start = self.rng.below(ready.len() as u64) as usize;
        out.publish(
            SubchannelState::Ready,
            Rc::new(InTurn {
                children: ready,
                next: Cell::new(start),
            }),
        );
    }
}

impl LoadBalancer for EndpointSharding {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: EndpointShardingConfig = config_of(&*update.config, NAME)?;
        self.child = config.child_config();
        let list = match update.endpoints {
            Ok(list) => list,
            Err(status) => {
                if self.names.is_empty() {
                    publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
                    return Err(status);
                }
                // Children keep their endpoints.
                return Ok(());
            }
        };
        if list.is_empty() {
            for name in std::mem::take(&mut self.names) {
                self.children.remove(&name);
            }
            self.order.clear();
            publish_fixed(SubchannelState::TransientFailure(no_endpoints()), out);
            out.request_resolution();
            return Err(no_endpoints());
        }
        self.order = list.iter().map(|e| child_name(e.id)).collect();
        let names: BTreeSet<Rc<str>> = self.order.iter().cloned().collect();
        for gone in self.names.difference(&names) {
            self.children.remove(gone);
        }
        self.names = names;
        let routed: Vec<EndpointState> = list
            .into_iter()
            .map(|mut e| {
                e.path.insert(0, child_name(e.id));
                e
            })
            .collect();
        self.children.set_attributes(update.attributes);
        self.children.set_endpoints(Ok(routed));
        for name in self.order.clone() {
            self.children
                .update(&name, self.child.clone(), false, now, out);
        }
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        if !self.children.endpoint_state(id, state, now, out).is_empty() {
            self.publish(out);
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        if !self.children.load_report(id, report, now, out).is_empty() {
            self.publish(out);
        }
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        let mut changed = false;
        for name in self.order.clone() {
            let idle = self
                .children
                .map
                .get(&name)
                .is_some_and(|c| matches!(c.state.state, SubchannelState::Idle));
            if idle {
                changed |= self.children.exit_idle(&name, now, out);
            }
        }
        if changed {
            self.publish(out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        if !self.children.timer(now, out).is_empty() {
            self.publish(out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.children.poll_timeout()
    }
}

/// Takes the ready children in turn.
struct InTurn {
    children: Vec<Rc<dyn EndpointPicker>>,
    next: Cell<usize>,
}

impl EndpointPicker for InTurn {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let i = self.next.get();
        self.next.set(i.wrapping_add(1));
        self.children[i % self.children.len()].pick(call)
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Harness, S, config, endpoints, failure, kind};
    use super::*;

    fn sharding(child: &str, lazy: bool) -> Harness {
        let mut h = Harness::new(r#"[{"round_robin": {}}]"#);
        h.config = Rc::new(EndpointShardingConfig {
            child: config(child),
            lazy,
        });
        h.lb = h.config.build(&BuildContext::detached(5));
        h
    }

    const PF: &str = r#"[{"pick_first": {}}]"#;

    #[test]
    fn a_child_per_endpoint_taken_in_turn() {
        let mut h = sharding(PF, false);
        h.update(endpoints([1, 2, 3])).unwrap();
        // Every pick_first child connects its endpoint.
        assert_eq!(h.connects(), [1, 2, 3]);
        assert_eq!(h.state(), S::Connecting);
        h.ready([1, 3]);
        let s = h.spread(100);
        assert_eq!((s[&1], s[&3]), (50, 50));
        h.set(1, failure("x"));
        h.set(3, failure("y"));
        // Endpoint 2 is still connecting.
        assert_eq!(h.state(), S::Connecting);
        h.set(2, failure("z"));
        // pick_first children that lose their endpoint go idle until a call.
        assert_eq!(h.state(), S::Idle);
        // Removed endpoints lose their child at once.
        h.update(endpoints([2])).unwrap();
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.spread(5).keys().copied().collect::<Vec<_>>(), [2]);
    }

    #[test]
    fn lazy_children_connect_on_the_first_call() {
        let mut h = sharding(PF, true);
        h.update(endpoints([1, 2])).unwrap();
        assert!(h.connects().is_empty());
        assert_eq!(h.state(), S::Idle);
        assert_eq!(kind(&h.pick()), "exit idle");
        h.exit_idle();
        assert_eq!(h.connects(), [1, 2]);
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.picked(), 2);
    }
}
