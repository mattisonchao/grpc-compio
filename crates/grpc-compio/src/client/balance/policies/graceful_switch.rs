//! Graceful switch: runs a policy, and when an update brings a config of a
//! different policy, builds the new one beside the old and switches only
//! once the new one is no longer connecting (or the old one stops being
//! ready). Calls keep using the old policy's picker until then, so a policy
//! change doesn't make calls wait.
//!
//! Every parent uses it for its children, and the channel for its top
//! policy. It also remembers the state of every endpoint, and tells a new
//! policy the states that aren't idle (a new policy assumes all are idle).

use std::collections::HashMap;
use std::time::Instant;

use super::BuildContext;
use super::{
    EndpointId, LbConfig, LoadBalancer, LoadReport, Output, PickerUpdate, Rng, SubchannelState,
    Update, earliest,
};
use crate::Status;

struct Slot {
    name: &'static str,
    policy: Box<dyn LoadBalancer>,
    /// What it last published.
    state: Option<PickerUpdate>,
    /// Its outputs, before they are passed on.
    scratch: Output,
    /// It asked the channel for endpoints of its own, and hasn't let them
    /// go.
    owns: bool,
}

impl Slot {
    fn new(config: &dyn LbConfig, ctx: &BuildContext) -> Self {
        Slot {
            name: config.name(),
            policy: config.build(ctx),
            state: None,
            scratch: Output::default(),
            owns: false,
        }
    }

    /// Moves its outputs into `out` (keeping its state).
    fn drain(&mut self, out: &mut Output) {
        if let Some(state) = out.absorb(&mut self.scratch, false) {
            self.state = Some(state);
        }
        // The channel hears its top policy's own endpoints (and only its).
        if let Some(own) = self.scratch.own_endpoints.take() {
            self.owns = !own.is_empty();
            out.own_endpoints = Some(own);
        }
    }

    /// It goes: the endpoints it asked for go too, unless the other policy
    /// asked for some in `out` already.
    fn release(self, out: &mut Output) {
        if self.owns {
            out.own_endpoints.get_or_insert_with(Vec::new);
        }
    }

    fn is_connecting(&self) -> bool {
        self.state
            .as_ref()
            .is_none_or(|s| matches!(s.state, SubchannelState::Connecting))
    }

    fn is_ready(&self) -> bool {
        self.state.as_ref().is_some_and(|s| s.state.is_ready())
    }
}

/// A policy that may be swapped for another without a gap.
///
/// It is a [`LoadBalancer`] that takes a config of any policy: the first
/// update builds that policy, and an update with another policy's config
/// switches to it gracefully (see the module docs).
pub struct GracefulSwitch {
    current: Option<Slot>,
    pending: Option<Slot>,
    /// The last non-idle state of each endpoint of the last update.
    states: HashMap<EndpointId, SubchannelState>,
    ctx: BuildContext,
    rng: Rng,
}

impl GracefulSwitch {
    /// No policy yet: the first update builds one, with `ctx`'s waker and
    /// a seed from it.
    pub fn new(ctx: BuildContext) -> Self {
        GracefulSwitch {
            current: None,
            pending: None,
            states: HashMap::new(),
            rng: Rng::new(ctx.seed()),
            ctx,
        }
    }

    /// Endpoint states a new policy should hear (from before this switch
    /// existed).
    pub fn seed_states(&mut self, states: impl IntoIterator<Item = (EndpointId, SubchannelState)>) {
        for (id, state) in states {
            if !matches!(state, SubchannelState::Idle) {
                self.states.insert(id, state);
            }
        }
    }

    /// The name of the policy in use, if any.
    pub fn current_name(&self) -> Option<&'static str> {
        self.current.as_ref().map(|s| s.name)
    }

    /// The name of the policy being switched to, if any.
    pub fn pending_name(&self) -> Option<&'static str> {
        self.pending.as_ref().map(|s| s.name)
    }

    /// Tells a new policy what its endpoints are doing.
    fn replay(&self, slot: &mut Slot, endpoints: &[EndpointId], now: Instant) {
        for id in endpoints {
            if let Some(state) = self.states.get(id) {
                slot.policy
                    .endpoint_state(*id, state, now, &mut slot.scratch);
            }
        }
    }

    /// Switches to the pending policy when it is ready to take over, and
    /// publishes the current policy's state when it changed.
    fn settle(&mut self, current_changed: bool, out: &mut Output) {
        let swap = match (&self.current, &self.pending) {
            (Some(current), Some(pending)) => !pending.is_connecting() || !current.is_ready(),
            _ => false,
        };
        if swap && let Some(old) = std::mem::replace(&mut self.current, self.pending.take()) {
            old.release(out);
        }
        if (swap || current_changed)
            && let Some(state) = self.current.as_ref().and_then(|c| c.state.clone())
        {
            out.state = Some(state);
        }
    }

    /// Runs `f` on both policies, and passes their outputs on.
    fn each(&mut self, out: &mut Output, mut f: impl FnMut(&mut dyn LoadBalancer, &mut Output)) {
        let mut changed = false;
        if let Some(current) = &mut self.current {
            f(&mut *current.policy, &mut current.scratch);
            changed = current.scratch.state.is_some();
            current.drain(out);
        }
        if let Some(pending) = &mut self.pending {
            f(&mut *pending.policy, &mut pending.scratch);
            pending.drain(out);
        }
        out.state = None;
        self.settle(changed, out);
    }
}

impl LoadBalancer for GracefulSwitch {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let name = update.config.name();
        let ids: Vec<EndpointId> = match &update.endpoints {
            Ok(list) => list.iter().map(|e| e.id).collect(),
            Err(_) => {
                // In order: a new child hears the states in this order, and
                // a map's own order differs from run to run.
                let mut ids: Vec<EndpointId> = self.states.keys().copied().collect();
                ids.sort_unstable();
                ids
            }
        };
        if update.endpoints.is_ok() {
            self.states.retain(|id, _| ids.contains(id));
        }
        let target_is_current = match (&self.current, &self.pending) {
            (None, _) => {
                let mut slot = Slot::new(&*update.config, &self.ctx.with_seed(self.rng.next_u64()));
                let result = slot.policy.update(update, now, &mut slot.scratch);
                self.replay(&mut slot, &ids, now);
                slot.drain(out);
                out.state = slot.state.clone();
                self.current = Some(slot);
                return result;
            }
            (Some(current), None) => current.name == name,
            (Some(current), Some(pending)) => {
                if pending.name == name {
                    false
                } else if current.name == name {
                    // Back to the policy in use: the switch is off.
                    if let Some(pending) = self.pending.take() {
                        pending.release(out);
                    }
                    true
                } else {
                    false
                }
            }
        };
        let mut current_changed = false;
        let result = if target_is_current {
            let current = self.current.as_mut().expect("checked");
            let result = current.policy.update(update, now, &mut current.scratch);
            current_changed = current.scratch.state.is_some();
            current.drain(out);
            result
        } else {
            if self.pending.as_ref().is_none_or(|p| p.name != name) {
                let new = Slot::new(&*update.config, &self.ctx.with_seed(self.rng.next_u64()));
                if let Some(old) = self.pending.replace(new) {
                    old.release(out);
                }
            }
            let mut pending = self.pending.take().expect("just made");
            let fresh = pending.state.is_none();
            let result = pending.policy.update(update, now, &mut pending.scratch);
            if fresh {
                self.replay(&mut pending, &ids, now);
            }
            pending.drain(out);
            self.pending = Some(pending);
            result
        };
        out.state = None;
        self.settle(current_changed, out);
        result
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        if matches!(state, SubchannelState::Idle) {
            self.states.remove(&id);
        } else {
            self.states.insert(id, state.clone());
        }
        self.each(out, |p, o| p.endpoint_state(id, state, now, o));
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        self.each(out, |p, o| p.load_report(id, report, now, o));
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        let mut changed = false;
        if let Some(current) = &mut self.current {
            current.policy.exit_idle(now, &mut current.scratch);
            changed = current.scratch.state.is_some();
            current.drain(out);
        }
        out.state = None;
        self.settle(changed, out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.each(out, |p, o| {
            if p.poll_timeout().is_some_and(|at| at <= now) {
                p.timer(now, o);
            }
        });
    }

    fn poll_timeout(&self) -> Option<Instant> {
        earliest(
            self.current.as_ref().and_then(|s| s.policy.poll_timeout()),
            self.pending.as_ref().and_then(|s| s.policy.poll_timeout()),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::super::testing::{S, config, endpoints, failure};
    use super::*;

    struct Run {
        lb: GracefulSwitch,
        now: Instant,
        last: Option<PickerUpdate>,
        connects: Vec<EndpointId>,
    }

    impl Run {
        fn new() -> Self {
            Run {
                lb: GracefulSwitch::new(BuildContext::detached(1)),
                now: Instant::now(),
                last: None,
                connects: Vec::new(),
            }
        }

        fn take(&mut self, mut out: Output) {
            self.connects.append(&mut out.connect);
            if out.state.is_some() {
                self.last = out.state;
            }
        }

        fn update(&mut self, json: &str, ids: impl IntoIterator<Item = EndpointId>) {
            let mut out = Output::default();
            let update = Update::new(Ok(endpoints(ids)), config(json));
            let _ = self.lb.update(update, self.now, &mut out);
            self.take(out);
        }

        fn set(&mut self, id: EndpointId, state: SubchannelState) {
            let mut out = Output::default();
            self.lb.endpoint_state(id, &state, self.now, &mut out);
            self.take(out);
        }

        fn state(&self) -> S {
            S::from(&self.last.as_ref().unwrap().state)
        }
    }

    const PF: &str = r#"[{"pick_first": {}}]"#;
    const RR: &str = r#"[{"round_robin": {}}]"#;
    const RH: &str = r#"[{"ring_hash_experimental": {}}]"#;

    #[test]
    fn keeps_the_old_policy_until_the_new_one_connects() {
        let mut r = Run::new();
        r.update(PF, [1, 2]);
        r.set(1, SubchannelState::Ready);
        assert_eq!(r.state(), S::Ready);
        r.connects.clear();
        r.update(RR, [1, 2]);
        // round_robin learns endpoint 1 is ready, so it is ready at once and
        // takes over.
        assert_eq!(r.lb.current_name(), Some("round_robin"));
        assert_eq!(r.lb.pending_name(), None);
        assert_eq!(r.state(), S::Ready);
        // It connects every endpoint, before it learns 1 is ready.
        assert_eq!(r.connects, [1, 2]);
    }

    #[test]
    fn a_connecting_new_policy_waits_while_the_old_one_is_ready() {
        let mut r = Run::new();
        r.update(RR, [1]);
        r.set(1, SubchannelState::Ready);
        // pick_first on a new endpoint: connecting.
        r.update(PF, [2]);
        assert_eq!(r.lb.current_name(), Some("round_robin"));
        assert_eq!(r.lb.pending_name(), Some("pick_first"));
        r.set(2, SubchannelState::Connecting);
        assert_eq!(r.lb.pending_name(), Some("pick_first"));
        // The new one fails: it takes over (it is no longer connecting).
        r.set(2, failure("down"));
        assert_eq!(r.lb.current_name(), Some("pick_first"));
        assert_eq!(r.state(), S::Failure("down".into()));
    }

    #[test]
    fn switches_when_the_old_policy_stops_being_ready() {
        let mut r = Run::new();
        r.update(RR, [1]);
        r.set(1, SubchannelState::Ready);
        r.update(PF, [2]);
        r.set(2, SubchannelState::Connecting);
        assert_eq!(r.lb.pending_name(), Some("pick_first"));
        r.set(1, failure("old down"));
        assert_eq!(r.lb.current_name(), Some("pick_first"));
        assert_eq!(r.state(), S::Connecting);
    }

    #[test]
    fn going_back_cancels_the_switch_and_idle_new_policy_takes_over() {
        let mut r = Run::new();
        r.update(RR, [1]);
        r.set(1, SubchannelState::Ready);
        r.update(PF, [2]);
        assert_eq!(r.lb.pending_name(), Some("pick_first"));
        r.update(RR, [1]);
        assert_eq!(r.lb.pending_name(), None);
        assert_eq!(r.lb.current_name(), Some("round_robin"));
        // ring_hash starts idle: not connecting, so it takes over.
        r.update(RH, [2]);
        assert_eq!(r.lb.current_name(), Some("ring_hash_experimental"));
        assert_eq!(r.state(), S::Idle);
    }
}
