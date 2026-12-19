//! pick_first, gRPC's default policy: one connection, to the first address
//! that works.
//!
//! As gRFC A61, without the connection-attempt timer: a first pass tries the
//! addresses in order, one at a time. If all fail, the policy reports the
//! failure, asks the resolver to look again, and from then on (steady state)
//! reconnects each address as soon as its backoff is over, asking the
//! resolver again after as many failures as there are addresses. The first
//! connection that becomes ready is used until it ends; then the policy goes
//! idle, and the next call starts a new pass.

use super::{
    Controller, LbPolicy, LbState, SubchannelId, SubchannelState, Target, dedup, no_addresses,
};
use crate::Status;

#[derive(Default)]
pub(crate) struct PickFirst {
    /// The latest address list.
    targets: Vec<Target>,
    /// The subchannels of the current attempt, in order.
    subchannels: Vec<Subchannel>,
    phase: Phase,
    last_error: Option<Status>,
    /// Failures in steady state since the policy last asked the resolver.
    failures: usize,
}

struct Subchannel {
    target: Target,
    id: SubchannelId,
    state: SubchannelState,
}

#[derive(Default, Debug, Clone, Copy, PartialEq)]
enum Phase {
    /// No address list yet.
    #[default]
    Unstarted,
    /// The connection ended; the next call starts a pass.
    Idle,
    /// Trying the addresses in order; `next` is the one being tried.
    FirstPass { next: usize },
    /// Every address failed; reconnecting each once its backoff is over.
    Steady,
    /// Using this subchannel.
    Ready(SubchannelId),
}

impl PickFirst {
    /// Makes the subchannels match the address list, keeping the ones (and
    /// their state) still in it.
    fn reconcile(&mut self, ctl: &mut dyn Controller) {
        let mut old = std::mem::take(&mut self.subchannels);
        for target in &self.targets {
            match old.iter().position(|s| &s.target == target) {
                Some(i) => self.subchannels.push(old.swap_remove(i)),
                None => self.subchannels.push(Subchannel {
                    target: target.clone(),
                    id: ctl.new_subchannel(target),
                    state: SubchannelState::Idle,
                }),
            }
        }
        for s in old {
            ctl.remove_subchannel(s.id);
        }
    }

    fn remove_all(&mut self, ctl: &mut dyn Controller) {
        for s in self.subchannels.drain(..) {
            ctl.remove_subchannel(s.id);
        }
    }

    /// Starts a first pass over the address list.
    fn start_pass(&mut self, report_connecting: bool, ctl: &mut dyn Controller) {
        self.reconcile(ctl);
        self.phase = Phase::FirstPass { next: 0 };
        if report_connecting {
            ctl.update_state(LbState::Connecting);
        }
        self.advance(0, ctl);
    }

    /// Goes on with the first pass from address `from`: connects the next
    /// one not failing, or enters steady state when none is left.
    fn advance(&mut self, from: usize, ctl: &mut dyn Controller) {
        for i in from..self.subchannels.len() {
            let s = &self.subchannels[i];
            match s.state {
                SubchannelState::Idle => {
                    ctl.connect(s.id);
                    self.phase = Phase::FirstPass { next: i };
                    return;
                }
                SubchannelState::Connecting => {
                    self.phase = Phase::FirstPass { next: i };
                    return;
                }
                SubchannelState::Ready => {
                    self.select(i, ctl);
                    return;
                }
                SubchannelState::TransientFailure(_) => {}
            }
        }
        self.phase = Phase::Steady;
        self.failures = 0;
        ctl.update_state(LbState::TransientFailure(
            self.last_error.clone().unwrap_or_else(no_addresses),
        ));
        ctl.request_resolution();
        for s in &self.subchannels {
            if matches!(s.state, SubchannelState::Idle) {
                ctl.connect(s.id);
            }
        }
    }

    /// Uses subchannel `i`, dropping the others.
    fn select(&mut self, i: usize, ctl: &mut dyn Controller) {
        let chosen = self.subchannels.swap_remove(i);
        self.remove_all(ctl);
        let id = chosen.id;
        self.subchannels.push(chosen);
        self.phase = Phase::Ready(id);
        ctl.update_state(LbState::Ready(vec![id]));
    }
}

impl LbPolicy for PickFirst {
    fn resolver_update(
        &mut self,
        update: Result<Vec<Target>, Status>,
        ctl: &mut dyn Controller,
    ) -> Result<(), Status> {
        let targets = match update {
            Ok(targets) => dedup(targets),
            Err(status) => {
                match self.phase {
                    // Nothing to use: calls fail with the resolver's error.
                    Phase::Unstarted => ctl.update_state(LbState::TransientFailure(status.clone())),
                    Phase::Steady => {
                        self.last_error = Some(status.clone());
                        ctl.update_state(LbState::TransientFailure(status.clone()));
                    }
                    // Keep going with the list there is.
                    Phase::Idle | Phase::FirstPass { .. } | Phase::Ready(_) => {}
                }
                return Err(status);
            }
        };
        if targets.is_empty() {
            self.targets.clear();
            self.remove_all(ctl);
            let status = no_addresses();
            self.last_error = Some(status.clone());
            self.phase = Phase::Steady;
            ctl.update_state(LbState::TransientFailure(status.clone()));
            ctl.request_resolution();
            return Err(status);
        }
        self.targets = targets;
        match self.phase {
            Phase::Unstarted => self.start_pass(true, ctl),
            // The next call connects to the new list.
            Phase::Idle => {}
            Phase::Ready(id) => {
                let selected = &self.subchannels[0];
                debug_assert_eq!(selected.id, id);
                if !self.targets.contains(&selected.target) {
                    self.remove_all(ctl);
                    self.start_pass(true, ctl);
                }
            }
            // A new pass over the new list, keeping what is known of the
            // addresses in both. Still failing until something connects.
            Phase::FirstPass { .. } => self.start_pass(false, ctl),
            Phase::Steady => self.start_pass(false, ctl),
        }
        Ok(())
    }

    fn subchannel_update(
        &mut self,
        id: SubchannelId,
        state: &SubchannelState,
        ctl: &mut dyn Controller,
    ) {
        let Some(i) = self.subchannels.iter().position(|s| s.id == id) else {
            return; // Removed.
        };
        self.subchannels[i].state = state.clone();
        match self.phase {
            Phase::Ready(selected) if selected == id => {
                if matches!(
                    state,
                    SubchannelState::Idle | SubchannelState::TransientFailure(_)
                ) {
                    // The connection ended: idle until the next call.
                    self.remove_all(ctl);
                    self.phase = Phase::Idle;
                    ctl.update_state(LbState::Idle);
                    ctl.request_resolution();
                }
            }
            Phase::FirstPass { next } => match state {
                SubchannelState::Ready => self.select(i, ctl),
                SubchannelState::TransientFailure(status) => {
                    self.last_error = Some(status.clone());
                    if i == next {
                        self.advance(next + 1, ctl);
                    }
                }
                // Addresses that failed earlier in the pass wait for the
                // next one.
                SubchannelState::Idle | SubchannelState::Connecting => {}
            },
            Phase::Steady => match state {
                SubchannelState::Ready => self.select(i, ctl),
                SubchannelState::Idle => ctl.connect(id),
                SubchannelState::TransientFailure(status) => {
                    self.last_error = Some(status.clone());
                    self.failures += 1;
                    if self.failures >= self.subchannels.len() {
                        self.failures = 0;
                        ctl.update_state(LbState::TransientFailure(status.clone()));
                        ctl.request_resolution();
                    }
                }
                SubchannelState::Connecting => {}
            },
            Phase::Unstarted | Phase::Idle | Phase::Ready(_) => {}
        }
    }

    fn exit_idle(&mut self, ctl: &mut dyn Controller) {
        if self.phase == Phase::Idle && !self.targets.is_empty() {
            self.start_pass(true, ctl);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Event, Fake, Lb, addr, failure, ready};
    use super::*;

    const NO_ADDRESSES: &str = "name resolver returned no addresses";

    /// A pick_first policy wired to a recording controller.
    #[derive(Default)]
    struct Rig {
        policy: PickFirst,
        ctl: Fake,
    }

    impl Rig {
        /// Resolves to the addresses 10.0.0.`n`.
        fn resolve(&mut self, hosts: &[u8]) -> Result<(), Status> {
            let targets = hosts.iter().map(|&n| addr(n)).collect();
            self.policy.resolver_update(Ok(targets), &mut self.ctl)
        }

        fn resolver_fails(&mut self, message: &str) {
            let err = self
                .policy
                .resolver_update(Err(Status::unavailable(message)), &mut self.ctl)
                .unwrap_err();
            assert_eq!(err.message(), message);
        }

        fn set(&mut self, id: SubchannelId, state: SubchannelState) {
            self.policy.subchannel_update(id, &state, &mut self.ctl);
        }

        fn exit_idle(&mut self) {
            self.policy.exit_idle(&mut self.ctl);
        }

        fn events(&mut self) -> Vec<Event> {
            self.ctl.take()
        }

        /// Resolves to 10.0.0.1..=n and fails every attempt of the first
        /// pass, leaving the policy in steady state.
        fn all_fail(&mut self, n: u8) {
            let hosts: Vec<u8> = (1..=n).collect();
            self.resolve(&hosts).unwrap();
            for id in 1..=u64::from(n) {
                self.set(id, failure(&format!("down {id}")));
            }
            self.events();
        }
    }

    fn failed(message: &str) -> Event {
        Event::Update(Lb::Failure(message.to_owned()))
    }

    #[test]
    fn first_pass_tries_one_address_at_a_time() {
        let mut rig = Rig::default();
        rig.resolve(&[7, 8, 9]).unwrap();
        assert_eq!(
            rig.events(),
            [
                Event::New(addr(7), 1),
                Event::New(addr(8), 2),
                Event::New(addr(9), 3),
                Event::Update(Lb::Connecting),
                Event::Connect(1),
            ]
        );

        rig.set(1, SubchannelState::Connecting);
        assert_eq!(rig.events(), []);
        rig.set(1, failure("refused"));
        assert_eq!(rig.events(), [Event::Connect(2)]);

        // The first to connect wins; the rest are dropped.
        rig.set(2, ready());
        assert_eq!(
            rig.events(),
            [
                Event::Remove(1),
                Event::Remove(3),
                Event::Update(Lb::Ready(vec![2]))
            ]
        );
    }

    #[test]
    fn repeated_addresses_share_a_subchannel() {
        let mut rig = Rig::default();
        rig.resolve(&[4, 5, 4, 4, 5]).unwrap();
        assert_eq!(
            rig.events(),
            [
                Event::New(addr(4), 1),
                Event::New(addr(5), 2),
                Event::Update(Lb::Connecting),
                Event::Connect(1),
            ]
        );
    }

    #[test]
    fn an_earlier_address_recovering_mid_pass_is_used() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2, 3]).unwrap();
        rig.events();
        rig.set(1, failure("refused"));
        rig.set(2, failure("refused"));
        assert_eq!(rig.events(), [Event::Connect(2), Event::Connect(3)]);

        // Address 1's backoff ends: it isn't retried during the pass...
        rig.set(1, SubchannelState::Idle);
        assert_eq!(rig.events(), []);
        // ...but if it connects anyway, it is taken.
        rig.set(1, ready());
        assert_eq!(
            rig.events(),
            [
                Event::Remove(3),
                Event::Remove(2),
                Event::Update(Lb::Ready(vec![1]))
            ]
        );
    }

    #[test]
    fn only_the_current_attempt_moves_the_pass_on() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2, 3]).unwrap();
        rig.set(1, failure("refused"));
        rig.events();
        // Subchannel 1 fails again while 2 is being tried.
        rig.set(1, failure("refused again"));
        assert_eq!(rig.events(), []);
        rig.set(2, failure("timed out"));
        assert_eq!(rig.events(), [Event::Connect(3)]);
    }

    #[test]
    fn a_failed_pass_reports_the_last_error_and_asks_again() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2]).unwrap();
        rig.events();
        rig.set(1, failure("refused"));
        rig.set(2, failure("no route to host"));
        assert_eq!(
            rig.events(),
            [
                Event::Connect(2),
                failed("no route to host"),
                Event::RequestResolution
            ]
        );
    }

    #[test]
    fn steady_state_reconnects_as_backoffs_end() {
        let mut rig = Rig::default();
        rig.all_fail(3);

        rig.set(3, SubchannelState::Idle);
        rig.set(1, SubchannelState::Idle);
        assert_eq!(rig.events(), [Event::Connect(3), Event::Connect(1)]);

        rig.set(3, SubchannelState::Connecting);
        rig.set(3, ready());
        assert_eq!(
            rig.events(),
            [
                Event::Remove(1),
                Event::Remove(2),
                Event::Update(Lb::Ready(vec![3]))
            ]
        );
    }

    #[test]
    fn steady_state_asks_the_resolver_once_per_round_of_failures() {
        let mut rig = Rig::default();
        rig.all_fail(3);
        for round in 0..2 {
            for id in [2, 3] {
                rig.set(id, failure("still down"));
                assert_eq!(rig.events(), [], "round {round}, subchannel {id}");
            }
            rig.set(1, failure(&format!("round {round}")));
            assert_eq!(
                rig.events(),
                [failed(&format!("round {round}")), Event::RequestResolution]
            );
        }
    }

    #[test]
    fn a_lost_connection_idles_until_the_next_call() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2]).unwrap();
        rig.set(1, ready());
        rig.events();

        rig.set(1, SubchannelState::Idle);
        assert_eq!(
            rig.events(),
            [
                Event::Remove(1),
                Event::Update(Lb::Idle),
                Event::RequestResolution
            ]
        );
        // Nothing happens until a call needs a connection.
        rig.set(1, ready());
        assert_eq!(rig.events(), []);

        rig.exit_idle();
        assert_eq!(
            rig.events(),
            [
                Event::New(addr(1), 3),
                Event::New(addr(2), 4),
                Event::Update(Lb::Connecting),
                Event::Connect(3),
            ]
        );
        // Asking again while a pass is running does nothing.
        rig.exit_idle();
        assert_eq!(rig.events(), []);
    }

    #[test]
    fn a_failed_connection_also_idles() {
        let mut rig = Rig::default();
        rig.resolve(&[1]).unwrap();
        rig.set(1, ready());
        rig.events();
        rig.set(1, failure("reset by peer"));
        assert_eq!(
            rig.events(),
            [
                Event::Remove(1),
                Event::Update(Lb::Idle),
                Event::RequestResolution
            ]
        );
    }

    #[test]
    fn idle_policy_waits_for_a_call_to_use_a_new_list() {
        let mut rig = Rig::default();
        rig.resolve(&[1]).unwrap();
        rig.set(1, ready());
        rig.set(1, SubchannelState::Idle);
        rig.events();

        rig.resolve(&[5, 6]).unwrap();
        assert_eq!(rig.events(), []);
        rig.exit_idle();
        assert_eq!(
            rig.events(),
            [
                Event::New(addr(5), 2),
                Event::New(addr(6), 3),
                Event::Update(Lb::Connecting),
                Event::Connect(2),
            ]
        );
    }

    #[test]
    fn the_connection_in_use_survives_updates_that_keep_it() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2]).unwrap();
        rig.set(2, ready());
        rig.events();

        rig.resolve(&[3, 2, 4]).unwrap();
        rig.resolve(&[2]).unwrap();
        assert_eq!(rig.events(), []);
    }

    #[test]
    fn an_update_without_the_connection_in_use_starts_over() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2]).unwrap();
        rig.set(1, ready());
        rig.events();

        rig.resolve(&[2, 3]).unwrap();
        assert_eq!(
            rig.events(),
            [
                Event::Remove(1),
                Event::New(addr(2), 3),
                Event::New(addr(3), 4),
                Event::Update(Lb::Connecting),
                Event::Connect(3),
            ]
        );
        // The dropped subchannel is no longer listened to.
        rig.set(1, SubchannelState::Idle);
        assert_eq!(rig.events(), []);
    }

    #[test]
    fn a_new_list_mid_pass_keeps_what_is_known() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2, 3]).unwrap();
        rig.set(1, failure("refused"));
        rig.events();

        // 1 is known to be failing, 2 is being tried, 3 goes away.
        rig.resolve(&[1, 4, 2]).unwrap();
        assert_eq!(
            rig.events(),
            [Event::New(addr(4), 4), Event::Remove(3), Event::Connect(4)]
        );
    }

    #[test]
    fn a_new_list_while_failing_keeps_failing_until_connected() {
        let mut rig = Rig::default();
        rig.all_fail(2);

        rig.resolve(&[2, 9]).unwrap();
        // Subchannel 2 is still failing, so the pass tries the new address,
        // without reporting connecting.
        assert_eq!(
            rig.events(),
            [Event::New(addr(9), 3), Event::Remove(1), Event::Connect(3)]
        );
        rig.set(3, ready());
        assert_eq!(
            rig.events(),
            [Event::Remove(2), Event::Update(Lb::Ready(vec![3]))]
        );
    }

    #[test]
    fn an_empty_list_drops_everything() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2]).unwrap();
        rig.events();

        let err = rig.resolve(&[]).unwrap_err();
        assert_eq!(err.message(), NO_ADDRESSES);
        assert_eq!(
            rig.events(),
            [
                Event::Remove(1),
                Event::Remove(2),
                failed(NO_ADDRESSES),
                Event::RequestResolution
            ]
        );
        rig.set(1, ready());
        assert_eq!(rig.events(), []);

        // The next list is tried straight away.
        rig.resolve(&[3]).unwrap();
        assert_eq!(rig.events(), [Event::New(addr(3), 3), Event::Connect(3)]);
    }

    #[test]
    fn resolver_errors_before_any_list_fail_calls() {
        let mut rig = Rig::default();
        rig.resolver_fails("dns lookup failed");
        assert_eq!(rig.events(), [failed("dns lookup failed")]);
    }

    #[test]
    fn resolver_errors_are_ignored_while_there_is_a_list_to_work_on() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2]).unwrap();
        rig.events();
        rig.resolver_fails("dns lookup failed");
        assert_eq!(rig.events(), []);

        rig.set(1, ready());
        rig.events();
        rig.resolver_fails("dns lookup failed");
        assert_eq!(rig.events(), []);
    }

    #[test]
    fn resolver_errors_while_failing_replace_the_reported_error() {
        let mut rig = Rig::default();
        rig.all_fail(2);
        rig.resolver_fails("dns lookup failed");
        assert_eq!(rig.events(), [failed("dns lookup failed")]);
        // The subchannels are kept and still retried.
        rig.set(1, SubchannelState::Idle);
        assert_eq!(rig.events(), [Event::Connect(1)]);
    }

    #[test]
    fn unknown_subchannels_are_ignored() {
        let mut rig = Rig::default();
        rig.set(1, ready());
        rig.resolve(&[1]).unwrap();
        rig.events();
        rig.set(42, ready());
        assert_eq!(rig.events(), []);
    }
}
