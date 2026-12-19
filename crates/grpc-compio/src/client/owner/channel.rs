//! The owner of a channel: its resolver results, its subchannels and its
//! load-balancing policy, as a sans-IO state machine; and the picker
//! snapshot it publishes for calls.
//!
//! The policy is driven only from here. It asks for subchannels and
//! publishes its state through [`Controller`], which this owner turns into
//! [`Action`]s for its driver. Calls never touch the owner: they read the
//! latest [`Snapshot`] from a [`Board`] and pick synchronously, and only
//! wait (on the board) when the snapshot says to queue.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::Status;
use crate::client::ConnectivityState;
use crate::client::balance::{
    Controller, LbPolicy, LbState, Policy, SubchannelId, SubchannelState, Target,
};

/// What happened, as the channel's driver saw it.
#[derive(Debug, Clone)]
pub(crate) enum Event {
    /// A call (or `Channel::ready`) is waiting for a connection, and the
    /// snapshot said the channel is idle.
    ExitIdle,
    /// The resolver produced an address list, or failed.
    Resolved(Result<Vec<Target>, Status>),
    /// A subchannel's connectivity changed.
    Subchannel {
        id: SubchannelId,
        state: SubchannelState,
    },
    /// The connections a subchannel takes calls on changed.
    SubchannelConns { id: SubchannelId },
    /// `Channel::close`: close every connection, failing their calls, and
    /// start over on the next call. The resolver keeps running.
    Close,
    /// No call has run for the idle timeout: let the connections go, and
    /// start over on the next call. No call is in progress, so the
    /// subchannels drain rather than fail anything. The resolver keeps
    /// running.
    EnterIdle,
    /// `Channel::shutdown`: close every connection, failing their calls,
    /// and stop the resolver, for good. Every later event is ignored.
    Shutdown,
}

/// What the driver must do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Action {
    /// Start the resolver (once, on the first call).
    StartResolver,
    /// Stop the resolver, for good (`Channel::shutdown`).
    StopResolver,
    /// Ask the resolver to look again.
    RequestResolution,
    /// Create an idle subchannel for `target`.
    CreateSubchannel { id: SubchannelId, target: Target },
    /// Start connecting a subchannel.
    ConnectSubchannel { id: SubchannelId },
    /// The policy dropped a subchannel: it takes no new calls, and closes
    /// once the calls on it end.
    RemoveSubchannel { id: SubchannelId },
    /// Close a subchannel now, failing its calls (`Channel::close` and
    /// `Channel::shutdown`).
    CloseSubchannel { id: SubchannelId },
    /// Publish a new snapshot, from [`ChannelOwner::view`].
    Publish,
}

/// What calls see, by subchannel id; the driver turns it into a
/// [`Snapshot`] of connection handles.
#[derive(Debug, Clone, Copy)]
pub(crate) enum View<'a> {
    Idle,
    Connecting,
    Ready(&'a [SubchannelId]),
    Failed(&'a Status),
    /// Shut down for good: every call fails.
    Shutdown,
}

/// The state machine of one channel.
pub(crate) struct ChannelOwner {
    kind: Policy,
    policy: Box<dyn LbPolicy>,
    subchannels: BTreeMap<SubchannelId, SubchannelState>,
    last_id: SubchannelId,
    /// What the policy last published.
    lb: LbState,
    /// The policy has the latest addresses: false until the first call, and
    /// again after `Close`.
    active: bool,
    resolver_started: bool,
    /// The latest resolver result, handed to the policy when it becomes
    /// active.
    latest: Option<Result<Vec<Target>, Status>>,
    /// `Shutdown` happened.
    shut: bool,
}

impl ChannelOwner {
    /// A channel whose addresses come from a resolver.
    pub(crate) fn new(policy: Policy) -> Self {
        let built = policy.build().0;
        ChannelOwner {
            kind: policy,
            policy: built,
            subchannels: BTreeMap::new(),
            last_id: 0,
            lb: LbState::Idle,
            active: false,
            resolver_started: false,
            latest: None,
            shut: false,
        }
    }

    /// A channel to a fixed list of targets, with no resolver to start.
    pub(crate) fn with_targets(policy: Policy, targets: Vec<Target>) -> Self {
        ChannelOwner {
            latest: Some(Ok(targets)),
            resolver_started: true,
            ..Self::new(policy)
        }
    }

    /// Whether its policy checks the health of its addresses.
    pub(crate) fn checks_health(&self) -> bool {
        self.kind.checks_health()
    }

    /// What calls should see now.
    pub(crate) fn view(&self) -> View<'_> {
        if self.shut {
            return View::Shutdown;
        }
        match &self.lb {
            LbState::Idle => View::Idle,
            LbState::Connecting => View::Connecting,
            LbState::Ready(ids) => View::Ready(ids),
            LbState::TransientFailure(status) => View::Failed(status),
        }
    }

    /// The subchannels, with their last known state.
    #[cfg(test)]
    pub(crate) fn subchannels(&self) -> impl Iterator<Item = (SubchannelId, &SubchannelState)> {
        self.subchannels.iter().map(|(id, state)| (*id, state))
    }

    /// Handles `event`, pushing what to do onto `out`.
    pub(crate) fn handle(&mut self, event: Event, out: &mut Vec<Action>) {
        if self.shut {
            return;
        }
        match event {
            Event::ExitIdle => {
                if !self.resolver_started {
                    self.resolver_started = true;
                    out.push(Action::StartResolver);
                }
                if !self.active {
                    self.active = true;
                    if let Some(update) = self.latest.clone() {
                        // A list the policy can't use is published as a
                        // failure by the policy itself.
                        let _ = self.with_policy(out, |p, ctl| p.resolver_update(update, ctl));
                    }
                } else if matches!(self.lb, LbState::Idle) {
                    self.with_policy(out, |p, ctl| p.exit_idle(ctl));
                }
            }
            Event::Resolved(update) => {
                self.latest = Some(update.clone());
                if self.active {
                    let _ = self.with_policy(out, |p, ctl| p.resolver_update(update, ctl));
                }
            }
            Event::Subchannel { id, state } => {
                let Some(known) = self.subchannels.get_mut(&id) else {
                    return;
                };
                *known = state.clone();
                self.with_policy(out, |p, ctl| p.subchannel_update(id, &state, ctl));
            }
            Event::SubchannelConns { id } => {
                if let LbState::Ready(ids) = &self.lb
                    && ids.contains(&id)
                {
                    out.push(Action::Publish);
                }
            }
            Event::EnterIdle => {
                self.active = false;
                for id in std::mem::take(&mut self.subchannels).into_keys() {
                    out.push(Action::RemoveSubchannel { id });
                }
                self.policy = self.kind.build().0;
                self.lb = LbState::Idle;
                out.push(Action::Publish);
            }
            Event::Close => self.close(out),
            Event::Shutdown => {
                self.close(out);
                self.shut = true;
                if self.resolver_started {
                    out.push(Action::StopResolver);
                }
            }
        }
    }

    /// Closes every subchannel, failing their calls, and starts over idle.
    fn close(&mut self, out: &mut Vec<Action>) {
        self.active = false;
        for id in std::mem::take(&mut self.subchannels).into_keys() {
            out.push(Action::CloseSubchannel { id });
        }
        self.policy = self.kind.build().0;
        self.lb = LbState::Idle;
        out.push(Action::Publish);
    }

    fn with_policy<T>(
        &mut self,
        out: &mut Vec<Action>,
        f: impl FnOnce(&mut dyn LbPolicy, &mut dyn Controller) -> T,
    ) -> T {
        let mut ctl = Ctl {
            subchannels: &mut self.subchannels,
            last_id: &mut self.last_id,
            lb: &mut self.lb,
            out,
        };
        f(&mut *self.policy, &mut ctl)
    }
}

impl std::fmt::Debug for ChannelOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelOwner")
            .field("policy", &self.kind)
            .field("subchannels", &self.subchannels.len())
            .field("lb", &self.lb)
            .field("active", &self.active)
            .finish()
    }
}

/// What the policy does to the channel, as actions.
struct Ctl<'a> {
    subchannels: &'a mut BTreeMap<SubchannelId, SubchannelState>,
    last_id: &'a mut SubchannelId,
    lb: &'a mut LbState,
    out: &'a mut Vec<Action>,
}

impl Controller for Ctl<'_> {
    fn new_subchannel(&mut self, target: &Target) -> SubchannelId {
        *self.last_id += 1;
        let id = *self.last_id;
        self.subchannels.insert(id, SubchannelState::Idle);
        self.out.push(Action::CreateSubchannel {
            id,
            target: target.clone(),
        });
        id
    }

    fn remove_subchannel(&mut self, id: SubchannelId) {
        if self.subchannels.remove(&id).is_some() {
            self.out.push(Action::RemoveSubchannel { id });
        }
    }

    fn connect(&mut self, id: SubchannelId) {
        if self.subchannels.contains_key(&id) {
            self.out.push(Action::ConnectSubchannel { id });
        }
    }

    fn update_state(&mut self, state: LbState) {
        let state = match state {
            LbState::Ready(mut ids) => {
                ids.retain(|id| self.subchannels.contains_key(id));
                if ids.is_empty() {
                    LbState::Connecting
                } else {
                    LbState::Ready(ids)
                }
            }
            other => other,
        };
        // A state calls already see wakes nobody. A failure is published
        // again, as its status may differ.
        let same = match (&*self.lb, &state) {
            (LbState::Idle, LbState::Idle) | (LbState::Connecting, LbState::Connecting) => true,
            (LbState::Ready(old), LbState::Ready(new)) => old == new,
            _ => false,
        };
        *self.lb = state;
        if !same {
            self.out.push(Action::Publish);
        }
    }

    fn request_resolution(&mut self) {
        self.out.push(Action::RequestResolution);
    }
}

/// An immutable picture of what calls may do, published by the channel's
/// owner. `H` is a handle to a ready subchannel's connections.
#[derive(Debug)]
pub(crate) enum Snapshot<H> {
    Idle,
    Connecting,
    Ready(Box<[H]>),
    Failed(Status),
    /// The channel was shut down: every call fails, even one that waits
    /// for ready.
    Shutdown,
}

/// The outcome of a pick.
#[derive(Debug)]
pub(crate) enum Pick<'a, H> {
    /// Go on this subchannel.
    Go(&'a H),
    /// Wait for the next snapshot. With `exit_idle`, first tell the owner
    /// ([`Event::ExitIdle`]).
    Queue { exit_idle: bool },
    /// Fail the call.
    Fail(Status),
}

impl<H> Snapshot<H> {
    /// Picks for a call. `choose` gets the ready handles (never empty) and
    /// returns an index, which wraps around.
    pub(crate) fn pick(
        &self,
        wait_for_ready: bool,
        choose: impl FnOnce(&[H]) -> usize,
    ) -> Pick<'_, H> {
        match self {
            Snapshot::Ready(ready) => Pick::Go(&ready[choose(ready) % ready.len()]),
            Snapshot::Idle => Pick::Queue { exit_idle: true },
            Snapshot::Connecting => Pick::Queue { exit_idle: false },
            Snapshot::Failed(_) if wait_for_ready => Pick::Queue { exit_idle: false },
            Snapshot::Failed(status) => Pick::Fail(status.clone()),
            Snapshot::Shutdown => Pick::Fail(shut_down()),
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        matches!(self, Snapshot::Ready(_))
    }

    /// The channel's connectivity state, as this snapshot shows it.
    pub(crate) fn connectivity(&self) -> ConnectivityState {
        match self {
            Snapshot::Idle => ConnectivityState::Idle,
            Snapshot::Connecting => ConnectivityState::Connecting,
            Snapshot::Ready(_) => ConnectivityState::Ready,
            Snapshot::Failed(_) => ConnectivityState::TransientFailure,
            Snapshot::Shutdown => ConnectivityState::Shutdown,
        }
    }
}

/// What a call on a shut-down channel ends with.
pub(crate) fn shut_down() -> Status {
    Status::cancelled("grpc: the client connection is closing")
}

/// The board calls read the channel's snapshot from.
pub(crate) type Board<H> = Watch<Snapshot<H>>;

/// A value one owner publishes and others read: the channel's snapshot, or
/// a subchannel's connections. Only the owner's driver publishes; readers
/// clone the current `Rc` and hold no borrow.
pub(crate) struct Watch<T> {
    current: RefCell<Rc<T>>,
    version: Cell<u64>,
    waiters: RefCell<Vec<Waker>>,
}

impl<T> Watch<T> {
    pub(crate) fn new(initial: T) -> Self {
        Watch {
            current: RefCell::new(Rc::new(initial)),
            version: Cell::new(0),
            waiters: RefCell::new(Vec::new()),
        }
    }

    /// The latest value and its version.
    pub(crate) fn current(&self) -> (Rc<T>, u64) {
        (self.current.borrow().clone(), self.version.get())
    }

    /// Replaces the value and wakes everyone waiting for a change.
    pub(crate) fn publish(&self, value: T) {
        let old = self.current.replace(Rc::new(value));
        self.version.set(self.version.get() + 1);
        // Wake outside any borrow; the old value may hold the last
        // reference to something with a destructor.
        let waiters = self.waiters.take();
        drop(old);
        for waker in waiters {
            waker.wake();
        }
    }

    /// Ready once a value newer than `version` is published.
    pub(crate) fn poll_changed(&self, cx: &mut Context<'_>, version: u64) -> Poll<()> {
        if self.version.get() != version {
            return Poll::Ready(());
        }
        let mut waiters = self.waiters.borrow_mut();
        if !waiters.iter().any(|w| w.will_wake(cx.waker())) {
            waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }

    /// Waits until a value newer than `version` is published.
    pub(crate) async fn changed(&self, version: u64) {
        poll_fn(|cx| self.poll_changed(cx, version)).await
    }
}

#[cfg(test)]
mod tests;
