//! Exact event sequences for the channel owner, with the real policies.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Wake};
use std::time::Duration;

use std::collections::BTreeSet;

use super::*;
use crate::metadata::MetadataMap;

fn addr(n: u8) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, n)), 1)
}

/// An update with an endpoint per address `ns`.
fn update(ns: &[u8]) -> ResolverUpdate {
    ResolverUpdate::new(ns.iter().map(|n| ResolvedEndpoint::new([addr(*n)])))
}

fn owner(policy: Policy) -> ChannelOwner {
    ChannelOwner::new(policy, Rc::new(Registry::default()), 1)
}

fn show(action: &Action) -> String {
    match action {
        Action::StartResolver => "start resolver".into(),
        Action::StopResolver => "stop resolver".into(),
        Action::RequestResolution => "resolve now".into(),
        Action::CreateSubchannel { id, target, .. } => match target {
            Target::Addresses(a) => format!("create {id} {}", a[0].ip()),
            Target::Endpoint(i) => format!("create {id} endpoint {i}"),
            Target::Given(given) => format!("create {id} given {}", given.id()),
        },
        Action::ConnectSubchannel { id } => format!("connect {id}"),
        Action::StopConnecting { id } => format!("stop connecting {id}"),
        Action::ReorderSubchannel { id, addresses } => {
            format!("reorder {id} {}", addresses[0].ip())
        }
        Action::RemoveSubchannel { id } => format!("remove {id}"),
        Action::CloseSubchannel { id } => format!("close {id}"),
        Action::Publish => "publish".into(),
    }
}

struct H {
    owner: ChannelOwner,
    now: Instant,
}

impl H {
    fn new(policy: Policy) -> Self {
        H {
            owner: owner(policy),
            now: Instant::now(),
        }
    }

    fn ev(&mut self, event: Event) -> Vec<String> {
        let mut out = Vec::new();
        self.owner.handle(event, self.now, &mut out);
        out.iter().map(show).collect()
    }

    fn resolved(&mut self, targets: &[u8]) -> Vec<String> {
        self.ev(Event::Resolved(Ok(update(targets))))
    }

    fn sub(&mut self, id: SubchannelId, state: SubchannelState) -> Vec<String> {
        self.ev(Event::Subchannel { id, state })
    }

    fn view(&self) -> String {
        if self.owner.view().shut {
            return "shutdown".into();
        }
        match self.owner.view().state {
            SubchannelState::Idle => "idle".into(),
            SubchannelState::Connecting => "connecting".into(),
            SubchannelState::Ready => format!("ready {:?}", self.owner.ready_ids()),
            SubchannelState::TransientFailure(status) => format!("failed: {}", status.message()),
        }
    }
}

fn failure(message: &str) -> SubchannelState {
    SubchannelState::TransientFailure(Status::unavailable(message))
}

fn args<'a>(metadata: &'a MetadataMap) -> PickArgs<'a> {
    static NONE: std::sync::LazyLock<http::Extensions> =
        std::sync::LazyLock::new(http::Extensions::new);
    PickArgs::new("/a/b", metadata, &NONE)
}

/// A ready snapshot over handles `ids`, round_robin-style.
fn ready_snapshot(ids: &[u8]) -> Snapshot<u8> {
    let mut owner = owner(Policy::RoundRobin);
    let now = Instant::now();
    let mut out = Vec::new();
    owner.handle(Event::ExitIdle, now, &mut out);
    owner.handle(Event::Resolved(Ok(update(ids))), now, &mut out);
    for id in 1..=ids.len() as u64 {
        let state = SubchannelState::Ready;
        owner.handle(Event::Subchannel { id, state }, now, &mut out);
    }
    let handles = (1..).zip(ids.iter().copied()).collect();
    let ready: Vec<u8> = owner
        .ready_ids()
        .iter()
        .map(|id| ids[*id as usize - 1])
        .collect();
    Snapshot::new(
        owner.view(),
        handles,
        owner.ready_ids().into(),
        ready.into(),
    )
}

mod events;
mod policies;
mod snapshots;
