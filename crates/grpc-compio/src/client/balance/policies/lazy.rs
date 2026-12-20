//! lazy: wraps a child policy and builds it only when the first call comes
//! ([`LoadBalancer::exit_idle`]). Until then it is idle, connects nothing,
//! and keeps the latest update and endpoint states for the child.
//!
//! It has no name in the registry: parents wrap a child config in
//! [`LazyConfig`] to make that child lazy (endpoint sharding does).

use std::any::Any;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Instant;

use super::BuildContext;
use super::graceful_switch::GracefulSwitch;
use super::{
    Attributes, EndpointId, EndpointState, LbConfig, LoadBalancer, LoadReport, Output,
    SubchannelState, Update, config_of, publish_fixed,
};
use crate::Status;

pub(super) const NAME: &str = "lazy";

/// The config of a lazy policy: `child`, built only when the first call
/// comes. It has no registry name; build it in code, as a parent's child
/// or with [`Policy::from_config`](crate::client::lb::Policy::from_config).
#[derive(Debug, Clone)]
pub struct LazyConfig {
    pub(crate) child: Rc<dyn LbConfig>,
}

impl LazyConfig {
    /// `child`, made lazy.
    pub fn new(child: Rc<dyn LbConfig>) -> Self {
        LazyConfig { child }
    }
}

impl LbConfig for LazyConfig {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(Lazy {
            child: None,
            endpoints: Ok(Vec::new()),
            attributes: Attributes::new(),
            config: self.child.clone(),
            states: HashMap::new(),
            ctx: ctx.clone(),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Lazy {
    /// Built by the first call.
    child: Option<GracefulSwitch>,
    /// The latest update, for the child once built.
    endpoints: Result<Vec<EndpointState>, Status>,
    attributes: Attributes,
    config: Rc<dyn LbConfig>,
    states: HashMap<EndpointId, SubchannelState>,
    ctx: BuildContext,
}

impl LoadBalancer for Lazy {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: LazyConfig = config_of(&*update.config, NAME)?;
        self.config = config.child.clone();
        if let Some(child) = &mut self.child {
            return child.update(
                Update {
                    endpoints: update.endpoints,
                    config: config.child,
                    attributes: update.attributes,
                },
                now,
                out,
            );
        }
        if let Ok(list) = &update.endpoints {
            self.states.retain(|id, _| list.iter().any(|e| e.id == *id));
        }
        if update.endpoints.is_ok() || self.endpoints.is_err() {
            self.endpoints = update.endpoints;
        }
        self.attributes = update.attributes;
        publish_fixed(SubchannelState::Idle, out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        match &mut self.child {
            Some(child) => child.endpoint_state(id, state, now, out),
            None => {
                self.states.insert(id, state.clone());
            }
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        if let Some(child) = &mut self.child {
            child.load_report(id, report, now, out);
        }
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        if let Some(child) = &mut self.child {
            return child.exit_idle(now, out);
        }
        let mut child = GracefulSwitch::new(self.ctx.clone());
        child.seed_states(self.states.drain());
        let endpoints = std::mem::replace(&mut self.endpoints, Ok(Vec::new()));
        // A child that can't use it publishes why.
        let _ = child.update(
            Update {
                endpoints,
                config: self.config.clone(),
                attributes: self.attributes.clone(),
            },
            now,
            out,
        );
        // A child that is idle after its update waits for calls: this is one.
        if out
            .state
            .as_ref()
            .is_some_and(|s| matches!(s.state, SubchannelState::Idle))
        {
            child.exit_idle(now, out);
        }
        self.child = Some(child);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        if let Some(child) = &mut self.child {
            child.timer(now, out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.child.as_ref().and_then(|c| c.poll_timeout())
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Harness, S, config, endpoints, kind};
    use super::*;

    fn lazy(child: &str) -> Harness {
        let mut h = Harness::new(r#"[{"round_robin": {}}]"#);
        h.config = Rc::new(LazyConfig {
            child: config(child),
        });
        h.lb = h.config.build(&BuildContext::detached(3));
        h
    }

    #[test]
    fn builds_the_child_on_the_first_call() {
        let mut h = lazy(r#"[{"round_robin": {}}]"#);
        h.update(endpoints([1, 2])).unwrap();
        assert!(h.connects().is_empty());
        assert_eq!(h.state(), S::Idle);
        assert_eq!(kind(&h.pick()), "exit idle");
        // An endpoint some other policy connected is remembered.
        h.set(2, SubchannelState::Ready);
        h.update(endpoints([1, 2, 3])).unwrap();
        h.exit_idle();
        // Connecting a ready endpoint again does nothing.
        assert_eq!(h.connects(), [1, 2, 3]);
        assert_eq!(h.state(), S::Ready);
        assert_eq!(h.picked(), 2);
        // From now on it passes everything through.
        h.set(1, SubchannelState::Ready);
        assert_eq!(h.spread(10).len(), 2);
    }

    #[test]
    fn exit_idle_reaches_a_lazy_child_that_waits_for_calls() {
        let mut h = lazy(r#"[{"ring_hash_experimental": {}}]"#);
        h.update(endpoints([1])).unwrap();
        h.exit_idle();
        assert_eq!(h.connects(), [1]);
    }
}
