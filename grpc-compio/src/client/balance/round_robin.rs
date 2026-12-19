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
// Ported from grpc-rust, grpc/src/client/load_balancing/round_robin.rs (at
// b3b7fa6e). The fake channel records what the
// policy does instead of checking pickers.
#[cfg(test)]
mod tests {
    use super::super::testing::{Event::*, Fake, Lb, addr, failure, ready};
    use super::*;

    fn new_env() -> (RoundRobin, Fake) {
        (RoundRobin::default(), Fake::default())
    }

    /// Sends two addresses and makes both ready; returns their subchannels.
    fn two_ready(rr: &mut RoundRobin, fake: &mut Fake) -> (u64, u64) {
        rr.resolver_update(Ok(vec![addr(1), addr(2)]), fake)
            .unwrap();
        assert_eq!(
            fake.take(),
            [
                New(addr(1), 1),
                New(addr(2), 2),
                Connect(1),
                Connect(2),
                Update(Lb::Connecting)
            ]
        );
        rr.subchannel_update(1, &ready(), fake);
        assert_eq!(fake.take(), [Update(Lb::Ready(vec![1]))]);
        rr.subchannel_update(2, &ready(), fake);
        assert_eq!(fake.take(), [Update(Lb::Ready(vec![1, 2]))]);
        (1, 2)
    }

    #[test]
    fn roundrobin_resolver_error_before_a_valid_update() {
        let (mut rr, mut fake) = new_env();
        let err = rr
            .resolver_update(Err(Status::unavailable("resolver error")), &mut fake)
            .unwrap_err();
        assert_eq!(err.message(), "resolver error");
        assert_eq!(fake.take(), [Update(Lb::Failure("resolver error".into()))]);
    }

    #[test]
    fn roundrobin_resolver_error_after_a_valid_update_in_ready() {
        let (mut rr, mut fake) = new_env();
        two_ready(&mut rr, &mut fake);
        let _ = rr.resolver_update(Err(Status::unavailable("resolver error")), &mut fake);
        // Keeps the subchannels it has.
        assert_eq!(fake.take(), [Update(Lb::Ready(vec![1, 2]))]);
    }

    #[test]
    fn roundrobin_resolver_error_after_a_valid_update_in_connecting() {
        let (mut rr, mut fake) = new_env();
        rr.resolver_update(Ok(vec![addr(1)]), &mut fake).unwrap();
        fake.take();
        let _ = rr.resolver_update(Err(Status::unavailable("resolver error")), &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Connecting)]);
    }

    #[test]
    fn roundrobin_resolver_error_after_a_valid_update_in_tf() {
        let (mut rr, mut fake) = new_env();
        rr.resolver_update(Ok(vec![addr(1)]), &mut fake).unwrap();
        fake.take();
        rr.subchannel_update(1, &failure("connection refused"), &mut fake);
        assert_eq!(
            fake.take(),
            [
                RequestResolution,
                Update(Lb::Failure("connection refused".into()))
            ]
        );
        let _ = rr.resolver_update(Err(Status::unavailable("resolver error")), &mut fake);
        assert_eq!(
            fake.take(),
            [Update(Lb::Failure("connection refused".into()))]
        );
    }

    // Round robin should round robin across endpoints: the picker gets every
    // ready subchannel, in order.
    #[test]
    fn roundrobin_picks_are_round_robin() {
        let (mut rr, mut fake) = new_env();
        two_ready(&mut rr, &mut fake);
    }

    // If round robin receives no endpoints in a resolver update, it should go
    // into transient failure.
    #[test]
    fn roundrobin_endpoints_removed() {
        let (mut rr, mut fake) = new_env();
        rr.resolver_update(Ok(vec![addr(1), addr(2)]), &mut fake)
            .unwrap();
        fake.take();
        assert!(rr.resolver_update(Ok(vec![]), &mut fake).is_err());
        assert_eq!(
            fake.take(),
            [
                Remove(1),
                Remove(2),
                Update(Lb::Failure(no_addresses().message().into())),
                RequestResolution
            ]
        );
    }

    // Round robin should only round robin across children that are ready. If a
    // child leaves the ready state, round robin should only pick from the
    // children that are still ready.
    #[test]
    fn roundrobin_one_endpoint_down() {
        let (mut rr, mut fake) = new_env();
        two_ready(&mut rr, &mut fake);
        rr.subchannel_update(2, &SubchannelState::Idle, &mut fake);
        assert_eq!(
            fake.take(),
            [Connect(2), RequestResolution, Update(Lb::Ready(vec![1]))]
        );
        rr.subchannel_update(2, &failure("endpoint down"), &mut fake);
        assert_eq!(fake.take(), [RequestResolution, Update(Lb::Ready(vec![1]))]);
    }

    // If round robin receives a resolver update that removes an endpoint and
    // adds a new one, the removed endpoint's subchannel is no longer picked
    // and is removed. It then round robins across the endpoint it still has
    // and the new one.
    #[test]
    fn roundrobin_pick_after_resolved_updated_hosts() {
        let (mut rr, mut fake) = new_env();
        two_ready(&mut rr, &mut fake);
        rr.resolver_update(Ok(vec![addr(2), addr(3)]), &mut fake)
            .unwrap();
        // Only one new subchannel; the second is kept.
        assert_eq!(
            fake.take(),
            [
                New(addr(3), 3),
                Remove(1),
                Connect(3),
                Update(Lb::Ready(vec![2]))
            ]
        );
        rr.subchannel_update(3, &ready(), &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Ready(vec![2, 3]))]);
        // Updates of the removed subchannel are ignored.
        rr.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        assert_eq!(fake.take(), []);
    }

    // Round robin should stay in transient failure until a child reports
    // ready.
    #[test]
    fn roundrobin_stay_transient_failure_until_ready() {
        let (mut rr, mut fake) = new_env();
        rr.resolver_update(Ok(vec![addr(1), addr(2)]), &mut fake)
            .unwrap();
        fake.take();
        let error = "test connection error 1";
        rr.subchannel_update(1, &failure(error), &mut fake);
        assert_eq!(fake.take(), [RequestResolution, Update(Lb::Connecting)]);
        rr.subchannel_update(2, &failure(error), &mut fake);
        assert_eq!(
            fake.take(),
            [RequestResolution, Update(Lb::Failure(error.into()))]
        );
        // Reconnecting after the backoff doesn't leave transient failure.
        rr.subchannel_update(1, &SubchannelState::Idle, &mut fake);
        assert_eq!(fake.take(), [Connect(1), Update(Lb::Failure(error.into()))]);
        rr.subchannel_update(1, &SubchannelState::Connecting, &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Failure(error.into()))]);
        rr.subchannel_update(1, &ready(), &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Ready(vec![1]))]);
    }

    // No endpoints from the resolver before any valid update: transient
    // failure.
    #[test]
    fn roundrobin_zero_endpoints_from_resolver_before_valid_update() {
        let (mut rr, mut fake) = new_env();
        assert!(rr.resolver_update(Ok(vec![]), &mut fake).is_err());
        assert_eq!(
            fake.take(),
            [
                Update(Lb::Failure(no_addresses().message().into())),
                RequestResolution
            ]
        );
    }

    // No endpoints after a valid update, once ready: transient failure.
    #[test]
    fn roundrobin_zero_endpoints_from_resolver_after_valid_update() {
        let (mut rr, mut fake) = new_env();
        rr.resolver_update(Ok(vec![addr(1)]), &mut fake).unwrap();
        rr.subchannel_update(1, &ready(), &mut fake);
        fake.take();
        assert!(rr.resolver_update(Ok(vec![]), &mut fake).is_err());
        assert_eq!(
            fake.take(),
            [
                Remove(1),
                Update(Lb::Failure(no_addresses().message().into())),
                RequestResolution
            ]
        );
    }

    // With several backends, the first one ready is the only one picked.
    #[test]
    fn roundrobin_with_multiple_backends_first_backend_is_ready() {
        let (mut rr, mut fake) = new_env();
        rr.resolver_update(Ok(vec![addr(1), addr(2)]), &mut fake)
            .unwrap();
        fake.take();
        rr.subchannel_update(1, &ready(), &mut fake);
        assert_eq!(fake.take(), [Update(Lb::Ready(vec![1]))]);
    }

    // An update that still has the ready subchannel keeps it, connects the
    // new addresses and stays ready.
    #[test]
    fn roundrobin_resolver_update_contains_currently_ready_subchannel() {
        let (mut rr, mut fake) = new_env();
        rr.resolver_update(Ok(vec![addr(1), addr(2)]), &mut fake)
            .unwrap();
        rr.subchannel_update(1, &ready(), &mut fake);
        fake.take();
        rr.resolver_update(Ok(vec![addr(4), addr(3), addr(2), addr(1)]), &mut fake)
            .unwrap();
        assert_eq!(
            fake.take(),
            [
                New(addr(4), 3),
                New(addr(3), 4),
                Connect(3),
                Connect(4),
                Update(Lb::Ready(vec![1]))
            ]
        );
    }

    #[test]
    fn duplicate_addresses_get_one_subchannel() {
        let (mut rr, mut fake) = new_env();
        rr.resolver_update(Ok(vec![addr(1), addr(1), addr(2)]), &mut fake)
            .unwrap();
        assert_eq!(
            fake.take(),
            [
                New(addr(1), 1),
                New(addr(2), 2),
                Connect(1),
                Connect(2),
                Update(Lb::Connecting)
            ]
        );
    }
}
