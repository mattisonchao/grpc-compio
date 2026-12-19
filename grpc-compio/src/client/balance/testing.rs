//! A fake channel for policy tests: it records what the policy does.

use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use super::{Controller, LbState, SubchannelId, SubchannelState, Target};
use crate::Status;

/// The published state, comparable.
#[derive(Debug, PartialEq)]
pub(super) enum Lb {
    Idle,
    Connecting,
    Ready(Vec<SubchannelId>),
    /// The message of the status calls fail with.
    Failure(String),
}

#[derive(Debug, PartialEq)]
pub(super) enum Event {
    New(Target, SubchannelId),
    Remove(SubchannelId),
    Connect(SubchannelId),
    Update(Lb),
    RequestResolution,
}

/// Records events; subchannel ids count from 1.
#[derive(Default)]
pub(super) struct Fake {
    created: SubchannelId,
    events: VecDeque<Event>,
}

impl Fake {
    /// The events since the last call.
    pub(super) fn take(&mut self) -> Vec<Event> {
        self.events.drain(..).collect()
    }
}

impl Controller for Fake {
    fn new_subchannel(&mut self, target: &Target) -> SubchannelId {
        self.created += 1;
        self.events
            .push_back(Event::New(target.clone(), self.created));
        self.created
    }

    fn remove_subchannel(&mut self, id: SubchannelId) {
        self.events.push_back(Event::Remove(id));
    }

    fn connect(&mut self, id: SubchannelId) {
        self.events.push_back(Event::Connect(id));
    }

    fn update_state(&mut self, state: LbState) {
        let lb = match state {
            LbState::Idle => Lb::Idle,
            LbState::Connecting => Lb::Connecting,
            LbState::Ready(ids) => Lb::Ready(ids),
            LbState::TransientFailure(status) => Lb::Failure(status.message().to_owned()),
        };
        self.events.push_back(Event::Update(lb));
    }

    fn request_resolution(&mut self) {
        self.events.push_back(Event::RequestResolution);
    }
}

/// The address 10.0.0.`n`:1.
pub(super) fn addr(n: u8) -> Target {
    Target::Address(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, n)), 1))
}

pub(super) fn ready() -> SubchannelState {
    SubchannelState::Ready
}

pub(super) fn failure(message: &str) -> SubchannelState {
    SubchannelState::TransientFailure(Status::unavailable(message))
}
