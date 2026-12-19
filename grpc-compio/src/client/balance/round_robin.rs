//! round_robin: a connection to every address, and calls spread across the
//! ready ones.

use super::{
    Controller, LbPolicy, LbState, SubchannelId, SubchannelState, Target, dedup, no_addresses,
};
use crate::Status;

/// gRPC's round_robin policy.
#[derive(Default)]
pub(crate) struct RoundRobin {
    /// One subchannel per address, in the resolver's order.
    subchannels: Vec<Subchannel>,
    /// In transient failure until a subchannel is ready: subchannels that
    /// reconnect after their backoff don't move it back to connecting.
    failing: bool,
    last_error: Option<Status>,
}

struct Subchannel {
    target: Target,
    id: SubchannelId,
    state: SubchannelState,
}

impl RoundRobin {
    fn fail(&mut self, status: Status, ctl: &mut dyn Controller) {
        self.failing = true;
        self.last_error = Some(status.clone());
        ctl.update_state(LbState::TransientFailure(status));
        ctl.request_resolution();
    }

    /// Publishes the state of the subchannels together: ready if any is,
    /// failing if all are (and until one is ready), connecting otherwise.
    fn publish(&mut self, ctl: &mut dyn Controller) {
        let ready: Vec<SubchannelId> = self
            .subchannels
            .iter()
            .filter(|s| matches!(s.state, SubchannelState::Ready))
            .map(|s| s.id)
            .collect();
        let state = if !ready.is_empty() {
            self.failing = false;
            LbState::Ready(ready)
        } else {
            let all_failed = self
                .subchannels
                .iter()
                .all(|s| matches!(s.state, SubchannelState::TransientFailure(_)));
            if all_failed {
                self.failing = true;
            }
            if self.failing {
                LbState::TransientFailure(self.last_error.clone().unwrap_or_else(no_addresses))
            } else {
                LbState::Connecting
            }
        };
        ctl.update_state(state);
    }
}

impl LbPolicy for RoundRobin {
    fn resolver_update(
        &mut self,
        update: Result<Vec<Target>, Status>,
        ctl: &mut dyn Controller,
    ) -> Result<(), Status> {
        let targets = match update {
            Ok(targets) => dedup(targets),
            Err(status) => {
                // Keep using the subchannels there are.
                if self.subchannels.is_empty() {
                    self.failing = true;
                    self.last_error = Some(status.clone());
                    ctl.update_state(LbState::TransientFailure(status.clone()));
                } else {
                    self.publish(ctl);
                }
                return Err(status);
            }
        };
        if targets.is_empty() {
            for s in self.subchannels.drain(..) {
                ctl.remove_subchannel(s.id);
            }
            let status = no_addresses();
            self.fail(status.clone(), ctl);
            return Err(status);
        }
        let mut old = std::mem::take(&mut self.subchannels);
        let mut fresh = Vec::new();
        for target in targets {
            match old.iter().position(|s| s.target == target) {
                Some(i) => self.subchannels.push(old.swap_remove(i)),
                None => {
                    let id = ctl.new_subchannel(&target);
                    fresh.push(id);
                    self.subchannels.push(Subchannel {
                        target,
                        id,
                        state: SubchannelState::Idle,
                    });
                }
            }
        }
        for s in old {
            ctl.remove_subchannel(s.id);
        }
        for id in fresh {
            ctl.connect(id);
        }
        self.publish(ctl);
        Ok(())
    }

    fn subchannel_update(
        &mut self,
        id: SubchannelId,
        state: &SubchannelState,
        ctl: &mut dyn Controller,
    ) {
        let Some(s) = self.subchannels.iter_mut().find(|s| s.id == id) else {
            return; // Removed.
        };
        let was_ready = matches!(s.state, SubchannelState::Ready);
        s.state = state.clone();
        match state {
            SubchannelState::Idle => {
                // Reconnect at once: after a disconnect, or once the backoff
                // of a failure is over.
                ctl.connect(id);
                if was_ready {
                    ctl.request_resolution();
                }
            }
            SubchannelState::TransientFailure(status) => {
                self.last_error = Some(status.clone());
                ctl.request_resolution();
            }
            SubchannelState::Connecting | SubchannelState::Ready => {}
        }
        self.publish(ctl);
    }

    fn exit_idle(&mut self, ctl: &mut dyn Controller) {
        for s in &self.subchannels {
            if matches!(s.state, SubchannelState::Idle) {
                ctl.connect(s.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Event, Fake, Lb, addr, failure, ready};
    use super::*;

    const NO_ADDRESSES: &str = "name resolver returned no addresses";

    /// A round_robin policy wired to a recording controller.
    #[derive(Default)]
    struct Rig {
        policy: RoundRobin,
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

        fn events(&mut self) -> Vec<Event> {
            self.ctl.take()
        }

        /// Resolves to 10.0.0.1..=n with every subchannel ready.
        fn all_ready(&mut self, n: u8) {
            let hosts: Vec<u8> = (1..=n).collect();
            self.resolve(&hosts).unwrap();
            for id in 1..=u64::from(n) {
                self.set(id, ready());
            }
            self.events();
        }
    }

    fn failed(message: &str) -> Event {
        Event::Update(Lb::Failure(message.to_owned()))
    }

    fn serving(ids: &[SubchannelId]) -> Event {
        Event::Update(Lb::Ready(ids.to_vec()))
    }

    #[test]
    fn connects_to_every_address_at_once() {
        let mut rig = Rig::default();
        rig.resolve(&[3, 1, 3, 2]).unwrap();
        assert_eq!(
            rig.events(),
            [
                Event::New(addr(3), 1),
                Event::New(addr(1), 2),
                Event::New(addr(2), 3),
                Event::Connect(1),
                Event::Connect(2),
                Event::Connect(3),
                Event::Update(Lb::Connecting),
            ]
        );
    }

    #[test]
    fn serves_from_the_ready_subchannels_in_address_order() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2, 3]).unwrap();
        rig.events();
        rig.set(3, SubchannelState::Connecting);
        assert_eq!(rig.events(), [Event::Update(Lb::Connecting)]);
        rig.set(3, ready());
        assert_eq!(rig.events(), [serving(&[3])]);
        rig.set(1, ready());
        assert_eq!(rig.events(), [serving(&[1, 3])]);
        rig.set(2, ready());
        assert_eq!(rig.events(), [serving(&[1, 2, 3])]);
    }

    #[test]
    fn a_dropped_connection_is_redialed_and_left_out() {
        let mut rig = Rig::default();
        rig.all_ready(3);
        rig.set(2, SubchannelState::Idle);
        assert_eq!(
            rig.events(),
            [
                Event::Connect(2),
                Event::RequestResolution,
                serving(&[1, 3])
            ]
        );
        rig.set(2, SubchannelState::Connecting);
        assert_eq!(rig.events(), [serving(&[1, 3])]);
        rig.set(2, ready());
        assert_eq!(rig.events(), [serving(&[1, 2, 3])]);
    }

    #[test]
    fn a_failure_asks_the_resolver_again() {
        let mut rig = Rig::default();
        rig.all_ready(2);
        rig.set(1, failure("reset"));
        assert_eq!(rig.events(), [Event::RequestResolution, serving(&[2])]);
        // The backoff ending redials without another resolution request.
        rig.set(1, SubchannelState::Idle);
        assert_eq!(rig.events(), [Event::Connect(1), serving(&[2])]);
    }

    #[test]
    fn failing_lasts_until_something_is_ready() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2]).unwrap();
        rig.events();
        rig.set(1, failure("refused"));
        assert_eq!(
            rig.events(),
            [Event::RequestResolution, Event::Update(Lb::Connecting)]
        );
        rig.set(2, failure("timed out"));
        assert_eq!(
            rig.events(),
            [Event::RequestResolution, failed("timed out")]
        );

        // Redialing after the backoff doesn't count as connecting again.
        rig.set(1, SubchannelState::Idle);
        assert_eq!(rig.events(), [Event::Connect(1), failed("timed out")]);
        rig.set(1, SubchannelState::Connecting);
        assert_eq!(rig.events(), [failed("timed out")]);
        rig.set(1, failure("refused again"));
        assert_eq!(
            rig.events(),
            [Event::RequestResolution, failed("refused again")]
        );

        rig.set(2, SubchannelState::Idle);
        rig.set(2, ready());
        assert_eq!(
            rig.events(),
            [Event::Connect(2), failed("refused again"), serving(&[2])]
        );
        // Recovered: losing it again means connecting, not failing.
        rig.set(2, SubchannelState::Idle);
        assert_eq!(
            rig.events(),
            [
                Event::Connect(2),
                Event::RequestResolution,
                Event::Update(Lb::Connecting)
            ]
        );
    }

    #[test]
    fn a_new_list_keeps_shared_addresses() {
        let mut rig = Rig::default();
        rig.all_ready(2);
        rig.resolve(&[2, 5]).unwrap();
        assert_eq!(
            rig.events(),
            [
                Event::New(addr(5), 3),
                Event::Remove(1),
                Event::Connect(3),
                serving(&[2])
            ]
        );
        // Subchannel 1 is gone; its updates no longer count.
        rig.set(1, failure("late"));
        assert_eq!(rig.events(), []);
        rig.set(3, ready());
        assert_eq!(rig.events(), [serving(&[2, 3])]);
    }

    #[test]
    fn an_empty_list_fails_everything() {
        let mut rig = Rig::default();
        rig.all_ready(2);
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

        // A list after that stays failing until a subchannel is ready.
        rig.resolve(&[4]).unwrap();
        assert_eq!(
            rig.events(),
            [
                Event::New(addr(4), 3),
                Event::Connect(3),
                failed(NO_ADDRESSES)
            ]
        );
        rig.set(3, ready());
        assert_eq!(rig.events(), [serving(&[3])]);
    }

    #[test]
    fn an_empty_first_list_fails() {
        let mut rig = Rig::default();
        assert!(rig.resolve(&[]).is_err());
        assert_eq!(
            rig.events(),
            [failed(NO_ADDRESSES), Event::RequestResolution]
        );
    }

    #[test]
    fn a_resolver_error_with_nothing_to_use_fails_calls() {
        let mut rig = Rig::default();
        rig.resolver_fails("SERVFAIL");
        assert_eq!(rig.events(), [failed("SERVFAIL")]);
    }

    #[test]
    fn a_resolver_error_keeps_the_current_subchannels() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2]).unwrap();
        rig.events();
        rig.resolver_fails("SERVFAIL");
        assert_eq!(rig.events(), [Event::Update(Lb::Connecting)]);

        rig.set(2, ready());
        rig.events();
        rig.resolver_fails("SERVFAIL");
        assert_eq!(rig.events(), [serving(&[2])]);

        rig.set(2, failure("gone"));
        rig.set(1, failure("gone too"));
        rig.events();
        rig.resolver_fails("SERVFAIL");
        assert_eq!(rig.events(), [failed("gone too")]);
    }

    #[test]
    fn exit_idle_dials_only_idle_subchannels() {
        let mut rig = Rig::default();
        rig.resolve(&[1, 2, 3]).unwrap();
        rig.set(1, ready());
        rig.set(2, failure("refused"));
        rig.events();
        // Subchannel 3 hasn't reported yet, so it still counts as idle.
        rig.policy.exit_idle(&mut rig.ctl);
        assert_eq!(rig.events(), [Event::Connect(3)]);
    }
}
