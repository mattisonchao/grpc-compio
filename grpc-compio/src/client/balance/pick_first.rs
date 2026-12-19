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

// The ported tests are covered by grpc-rust's MIT license:
//
// Copyright 2025 gRPC authors.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to
// deal in the Software without restriction, including without limitation the
// rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
// sell copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
// IN THE SOFTWARE.
//
// Ported from grpc-rust, grpc/src/client/load_balancing/pick_first.rs (at
// b3b7fa6e). Tests of features this policy doesn't
// have (address shuffling and interleaving, the connection-attempt timer,
// resolution notes, address attributes, shared subchannels) are left out.
// The fake channel records what the policy does instead of checking pickers.
#[cfg(test)]
mod tests {
    use super::super::testing::{Event::*, Fake, Lb, addr, failure, ready};
    use super::*;

    fn new_env() -> (PickFirst, Fake) {
        (PickFirst::default(), Fake::default())
    }

    /// Sends `n` addresses and fails the first; returns with the second
    /// connecting.
    fn first_fails(pf: &mut PickFirst, fake: &mut Fake, n: u8) {
        let targets = (1..=n).map(addr).collect();
        pf.resolver_update(Ok(targets), fake).unwrap();
        let mut want: Vec<_> = (1..=n).map(|i| New(addr(i), i as u64)).collect();
        want.extend([Update(Lb::Connecting), Connect(1)]);
        assert_eq!(fake.take(), want);
        pf.subchannel_update(1, &SubchannelState::Connecting, fake);
        pf.subchannel_update(1, &failure("connection refused"), fake);
        assert_eq!(fake.take(), [Connect(2)]);
    }

    /// Sends two addresses and connects to the first.
    fn first_ready(pf: &mut PickFirst, fake: &mut Fake) {
        pf.resolver_update(Ok(vec![addr(1), addr(2)]), fake)
            .unwrap();
        fake.take();
        pf.subchannel_update(1, &ready(), fake);
        assert_eq!(fake.take(), [Remove(2), Update(Lb::Ready(vec![1]))]);
    }

    // If the first address fails, the policy fails over to the second.
    #[test]
    fn test_pick_first_failover() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 2);
        pf.subchannel_update(2, &ready(), &mut fake);
        assert_eq!(fake.take(), [Remove(1), Update(Lb::Ready(vec![2]))]);
    }

    // With a subchannel selected that is still in a new update, the policy
    // keeps using it.
    #[test]
    fn test_pick_first_stickiness() {
        let (mut pf, mut fake) = new_env();
        first_ready(&mut pf, &mut fake);
        pf.resolver_update(Ok(vec![addr(2), addr(1), addr(3)]), &mut fake)
            .unwrap();
        // No new subchannels, connection attempts or state updates.
        assert_eq!(fake.take(), []);
        // Only the selected subchannel going idle moves the policy to idle.
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        assert_eq!(
            fake.take(),
            [Remove(1), Update(Lb::Idle), RequestResolution]
        );
    }

    // A selected subchannel missing from an update is dropped, and a new pass
    // starts.
    #[test]
    fn selected_subchannel_removed_by_update_starts_a_new_pass() {
        let (mut pf, mut fake) = new_env();
        first_ready(&mut pf, &mut fake);
        pf.resolver_update(Ok(vec![addr(3)]), &mut fake).unwrap();
        assert_eq!(
            fake.take(),
            [
                Remove(1),
                New(addr(3), 3),
                Update(Lb::Connecting),
                Connect(3)
            ]
        );
    }

    // Addresses that appear more than once get one subchannel.
    #[test]
    fn test_pick_first_duplicate_de_duplication() {
        let (mut pf, mut fake) = new_env();
        pf.resolver_update(Ok(vec![addr(1), addr(1), addr(2), addr(1)]), &mut fake)
            .unwrap();
        assert_eq!(
            fake.take(),
            [
                New(addr(1), 1),
                New(addr(2), 2),
                Update(Lb::Connecting),
                Connect(1)
            ]
        );
    }

    // An update with no addresses clears the subchannels, fails and asks the
    // resolver again.
    #[test]
    fn test_pick_first_empty_update_clears_state() {
        let (mut pf, mut fake) = new_env();
        first_ready(&mut pf, &mut fake);
        let err = pf.resolver_update(Ok(vec![]), &mut fake).unwrap_err();
        assert_eq!(err.message(), no_addresses().message());
        assert_eq!(
            fake.take(),
            [
                Remove(1),
                Update(Lb::Failure(no_addresses().message().into())),
                RequestResolution
            ]
        );
        // Updates from the old subchannel are ignored.
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        pf.subchannel_update(1, &ready(), &mut fake);
        assert_eq!(fake.take(), []);
        // A new list connects again.
        pf.resolver_update(Ok(vec![addr(1)]), &mut fake).unwrap();
        assert_eq!(fake.take(), [New(addr(1), 3), Connect(3)]);
        pf.subchannel_update(3, &ready(), &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Ready(vec![3]))]);
    }

    // In steady state the policy connects a subchannel as soon as it is idle
    // again, and switches to it once ready (gRFC A61).
    #[test]
    fn test_pick_first_steady_state_multi_backend() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 2);
        // While the second connects, the first's backoff ends: not retried
        // during the first pass.
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        assert_eq!(fake.take(), []);
        pf.subchannel_update(2, &failure("connection refused"), &mut fake);
        assert_eq!(
            fake.take(),
            [
                Update(Lb::Failure("connection refused".into())),
                RequestResolution,
                Connect(1)
            ]
        );
        pf.subchannel_update(1, &failure("again"), &mut fake);
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        assert_eq!(fake.take(), [Connect(1)]);
        pf.subchannel_update(1, &ready(), &mut fake);
        assert_eq!(fake.take(), [Remove(2), Update(Lb::Ready(vec![1]))]);
    }

    // In steady state the policy reports the latest error and asks the
    // resolver again after N (the number of subchannels) failures.
    #[test]
    fn test_pick_first_steady_state_reresolves_every_n_failures() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 2);
        pf.subchannel_update(2, &failure("addr2 failed"), &mut fake);
        assert_eq!(
            fake.take(),
            [
                Update(Lb::Failure("addr2 failed".into())),
                RequestResolution
            ]
        );
        for round in ["again", "third"] {
            pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
            assert_eq!(fake.take(), [Connect(1)]);
            pf.subchannel_update(1, &failure(&format!("addr1 {round}")), &mut fake);
            assert_eq!(fake.take(), []);
            pf.subchannel_update(2, &SubchannelState::Idle, &mut fake);
            assert_eq!(fake.take(), [Connect(2)]);
            let error = format!("addr2 {round}");
            pf.subchannel_update(2, &failure(&error), &mut fake);
            assert_eq!(fake.take(), [Update(Lb::Failure(error)), RequestResolution]);
        }
    }

    // A resolver update during the first pass keeps the failure state of the
    // addresses it still has, and starts over.
    #[test]
    fn test_pick_first_resolver_update_preserves_subchannel_failure_state() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 2);
        pf.resolver_update(Ok(vec![addr(1), addr(3), addr(2)]), &mut fake)
            .unwrap();
        // The first is still failing, so the pass skips it and tries the
        // new address.
        assert_eq!(fake.take(), [New(addr(3), 3), Connect(3)]);
    }

    // Updates of removed subchannels are ignored.
    #[test]
    fn test_pick_first_ignores_removed_subchannel_updates() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 2);
        pf.resolver_update(Ok(vec![addr(3)]), &mut fake).unwrap();
        assert_eq!(
            fake.take(),
            [New(addr(3), 3), Remove(1), Remove(2), Connect(3)]
        );
        pf.subchannel_update(2, &ready(), &mut fake);
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        assert_eq!(fake.take(), []);
    }

    // A failure of an address other than the one being tried doesn't move
    // the pass on.
    #[test]
    fn test_pick_first_ignores_stale_subchannel_failure_during_pass() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 3);
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        pf.subchannel_update(1, &SubchannelState::Connecting, &mut fake);
        pf.subchannel_update(1, &failure("stale"), &mut fake);
        assert_eq!(fake.take(), []);
    }

    // A resolver error while connecting changes nothing.
    #[test]
    fn test_pick_first_resolver_error_during_connecting() {
        let (mut pf, mut fake) = new_env();
        pf.resolver_update(Ok(vec![addr(1)]), &mut fake).unwrap();
        fake.take();
        assert!(
            pf.resolver_update(Err(Status::unavailable("dns down")), &mut fake)
                .is_err()
        );
        assert_eq!(fake.take(), []);
    }

    // A resolver error in transient failure keeps the subchannels and reports
    // the error.
    #[test]
    fn test_pick_first_resolver_error_in_transient_failure_keeps_subchannels() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 2);
        pf.subchannel_update(2, &failure("refused"), &mut fake);
        fake.take();
        let _ = pf.resolver_update(Err(Status::unavailable("dns down")), &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Failure("dns down".into()))]);
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        assert_eq!(fake.take(), [Connect(1)]);
    }

    // A resolver update in transient failure starts connecting at once, and
    // stays in transient failure until something connects.
    #[test]
    fn test_pick_first_sticky_transient_failure_across_resolver_updates() {
        let (mut pf, mut fake) = new_env();
        pf.resolver_update(Ok(vec![addr(1)]), &mut fake).unwrap();
        fake.take();
        pf.subchannel_update(1, &failure("refused"), &mut fake);
        assert_eq!(
            fake.take(),
            [Update(Lb::Failure("refused".into())), RequestResolution]
        );
        pf.resolver_update(Ok(vec![addr(2)]), &mut fake).unwrap();
        assert_eq!(fake.take(), [New(addr(2), 2), Remove(1), Connect(2)]);
        pf.subchannel_update(2, &ready(), &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Ready(vec![2]))]);
    }

    // A pass ends when every attempt in it fails.
    #[test]
    fn test_pick_first_pass_ends_when_every_attempt_in_it_fails() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 3);
        pf.subchannel_update(2, &failure("two"), &mut fake);
        assert_eq!(fake.take(), [Connect(3)]);
        pf.subchannel_update(3, &failure("three"), &mut fake);
        assert_eq!(
            fake.take(),
            [Update(Lb::Failure("three".into())), RequestResolution]
        );
    }

    // A subchannel that becomes ready during the pass, even one tried
    // earlier, is selected.
    #[test]
    fn test_pick_first_earlier_attempt_ready_is_selected() {
        let (mut pf, mut fake) = new_env();
        first_fails(&mut pf, &mut fake, 3);
        pf.subchannel_update(1, &ready(), &mut fake);
        assert_eq!(
            fake.take(),
            [Remove(3), Remove(2), Update(Lb::Ready(vec![1]))]
        );
    }

    // Once the connection ends the policy goes idle, without connecting until
    // a call comes; then a new pass tries every address again.
    #[test]
    fn test_pick_first_disconnect_to_idle_and_reconnect() {
        let (mut pf, mut fake) = new_env();
        first_ready(&mut pf, &mut fake);
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        assert_eq!(
            fake.take(),
            [Remove(1), Update(Lb::Idle), RequestResolution]
        );
        pf.exit_idle(&mut fake);
        assert_eq!(
            fake.take(),
            [
                New(addr(1), 3),
                New(addr(2), 4),
                Update(Lb::Connecting),
                Connect(3)
            ]
        );
        pf.subchannel_update(3, &failure("refused"), &mut fake);
        assert_eq!(fake.take(), [Connect(4)]);
    }

    // A resolver update while idle stores the list without connecting; the
    // next call connects to it.
    #[test]
    fn test_pick_first_resolver_update_after_disconnect_stays_idle() {
        let (mut pf, mut fake) = new_env();
        first_ready(&mut pf, &mut fake);
        pf.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        fake.take();
        pf.resolver_update(Ok(vec![addr(3), addr(4)]), &mut fake)
            .unwrap();
        let _ = pf.resolver_update(Err(Status::unavailable("ignored")), &mut fake);
        assert_eq!(fake.take(), []);
        pf.exit_idle(&mut fake);
        assert_eq!(
            fake.take(),
            [
                New(addr(3), 3),
                New(addr(4), 4),
                Update(Lb::Connecting),
                Connect(3)
            ]
        );
    }

    // exit_idle does nothing unless idle.
    #[test]
    fn test_pick_first_exit_idle() {
        let (mut pf, mut fake) = new_env();
        pf.exit_idle(&mut fake);
        first_ready(&mut pf, &mut fake);
        pf.exit_idle(&mut fake);
        assert_eq!(fake.take(), []);
    }

    // A resolver error before any list fails calls with it.
    #[test]
    fn resolver_error_before_a_list() {
        let (mut pf, mut fake) = new_env();
        let _ = pf.resolver_update(Err(Status::unavailable("dns down")), &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Failure("dns down".into()))]);
        pf.resolver_update(Ok(vec![addr(1)]), &mut fake).unwrap();
        assert_eq!(
            fake.take(),
            [New(addr(1), 1), Update(Lb::Connecting), Connect(1)]
        );
    }
}
