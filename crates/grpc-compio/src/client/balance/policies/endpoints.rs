//! The endpoint list of a leaf policy and the state of each endpoint, with
//! gRPC's sticky transient failure.

use std::collections::HashMap;
use std::rc::Rc;

use super::{CallCounter, EndpointId, EndpointState, SubchannelState, no_endpoints};
use crate::Status;

/// One endpoint and what the policy knows of it.
#[derive(Debug)]
pub(super) struct Tracked {
    pub(super) endpoint: EndpointState,
    /// The last state its subchannel reported.
    pub(super) raw: SubchannelState,
    /// Set when it failed, until it is ready again: meanwhile it counts as
    /// failing, even while it reconnects.
    pub(super) failure: Option<Status>,
    /// Its calls, for policies that count them.
    pub(super) counter: Rc<CallCounter>,
}

impl Tracked {
    /// The state the policy treats it as in.
    pub(super) fn state(&self) -> SubchannelState {
        match &self.failure {
            Some(status) => SubchannelState::TransientFailure(status.clone()),
            None => self.raw.clone(),
        }
    }

    pub(super) fn is_ready(&self) -> bool {
        self.failure.is_none() && self.raw.is_ready()
    }
}

/// What a state report changed.
#[derive(Debug, Clone, Copy)]
pub(super) struct Change {
    pub(super) index: usize,
    pub(super) was_ready: bool,
    /// It reported idle while failing: its backoff is over, and it should
    /// try again.
    pub(super) backoff_over: bool,
    /// It reported transient failure.
    pub(super) failed: bool,
}

/// The endpoints of a policy in the resolver's order.
#[derive(Debug, Default)]
pub(super) struct Endpoints {
    pub(super) list: Vec<Tracked>,
    index: HashMap<EndpointId, usize>,
}

impl Endpoints {
    /// Replaces the list, keeping what is known of endpoints that stay. New
    /// endpoints start idle. Repeated ids keep their first place. Returns
    /// the ids that are new.
    pub(super) fn set(&mut self, endpoints: Vec<EndpointState>) -> Vec<EndpointId> {
        let mut old: HashMap<EndpointId, Tracked> =
            self.list.drain(..).map(|t| (t.endpoint.id, t)).collect();
        self.index.clear();
        let mut added = Vec::new();
        for endpoint in endpoints {
            if self.index.contains_key(&endpoint.id) {
                continue;
            }
            self.index.insert(endpoint.id, self.list.len());
            let tracked = match old.remove(&endpoint.id) {
                Some(mut t) => {
                    t.endpoint = endpoint;
                    t
                }
                None => {
                    added.push(endpoint.id);
                    Tracked {
                        endpoint,
                        raw: SubchannelState::Idle,
                        failure: None,
                        counter: Rc::default(),
                    }
                }
            };
            self.list.push(tracked);
        }
        added
    }

    pub(super) fn len(&self) -> usize {
        self.list.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    pub(super) fn position(&self, id: EndpointId) -> Option<usize> {
        self.index.get(&id).copied()
    }

    pub(super) fn get(&self, id: EndpointId) -> Option<&Tracked> {
        self.position(id).map(|i| &self.list[i])
    }

    /// Records a state report; `None` for an unknown endpoint.
    pub(super) fn report(&mut self, id: EndpointId, state: &SubchannelState) -> Option<Change> {
        let index = self.position(id)?;
        let t = &mut self.list[index];
        let was_ready = t.is_ready();
        let mut change = Change {
            index,
            was_ready,
            backoff_over: false,
            failed: false,
        };
        match state {
            SubchannelState::Ready => t.failure = None,
            SubchannelState::TransientFailure(status) => {
                t.failure = Some(status.clone());
                change.failed = true;
            }
            SubchannelState::Idle => change.backoff_over = t.failure.is_some(),
            SubchannelState::Connecting => {}
        }
        t.raw = state.clone();
        Some(change)
    }

    /// The state of the endpoints together, as gRPC's round_robin and
    /// least_request report it: ready if any is, else connecting if any is,
    /// else idle if any is, else failing with the last failure.
    pub(super) fn aggregate(&self) -> SubchannelState {
        let mut connecting = false;
        let mut idle = false;
        let mut failure = None;
        for t in &self.list {
            match t.state() {
                SubchannelState::Ready => return SubchannelState::Ready,
                SubchannelState::Connecting => connecting = true,
                SubchannelState::Idle => idle = true,
                SubchannelState::TransientFailure(status) => failure = Some(status),
            }
        }
        if connecting {
            SubchannelState::Connecting
        } else if idle {
            SubchannelState::Idle
        } else {
            SubchannelState::TransientFailure(failure.unwrap_or_else(no_endpoints))
        }
    }

    /// The ids of the ready endpoints, in order.
    pub(super) fn ready(&self) -> impl Iterator<Item = &Tracked> {
        self.list.iter().filter(|t| t.is_ready())
    }
}

#[cfg(test)]
mod tests;
