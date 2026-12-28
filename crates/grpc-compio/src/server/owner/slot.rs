//! The state of a server on one slot, without any I/O.
//!
//! [`SlotState`] decides when to accept, keeps the registry of the
//! connections it spawned, and runs the shutdown:
//!
//! 1. **Accepting**: every accepted connection is registered and spawned,
//!    unless the slot already serves its most connections
//!    (`Server::max_connections`): then the new one is closed at once, as
//!    gRPC C++ does past `GRPC_ARG_MAX_ALLOWED_INCOMING_CONNECTIONS`. An
//!    accept that fails for a reason that clears up by itself pauses
//!    accepting for a while (5 ms, doubling up to 1 s, as grpc-go does).
//!    When the listener is a stream of incoming connections that ends, the
//!    slot is **exhausted**: it accepts no more but serves on, and is done
//!    once its connections have ended (or drains on a shutdown).
//! 2. **Draining**: the shutdown was requested, or accepting failed for
//!    good. Accepting stops, every connection is told to GOAWAY, and the
//!    slot waits for them, and for the calls other slots handed it, to end.
//!    A shutdown with a grace cancels the calls still running once the
//!    grace has passed.
//! 3. **Done**: every connection and handed call ended, and every handler of
//!    a shielded service, which may outlive its connection; the server
//!    returns.
//!
//! Calls other slots hand over (inbox messages) are taken until the end,
//! and counted like connections until they end: a server never returns
//! while a call it runs is open, wherever the call came from.

use crate::util::later;
use std::collections::HashSet;
use std::time::{Duration, Instant};

/// The delay after the first of the accepts that fail in a row.
pub(crate) const FIRST_ACCEPT_DELAY: Duration = Duration::from_millis(5);

/// The longest delay after an accept that failed.
pub(crate) const MAX_ACCEPT_DELAY: Duration = Duration::from_secs(1);

/// Names one connection of the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ConnId(u64);

/// Something that happened on the slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// The listener accepted a connection.
    Accepted,
    /// Accepting failed; `temporary` when it clears up by itself.
    AcceptFailed { temporary: bool },
    /// The listener's stream of incoming connections ended.
    IncomingEnded,
    /// The shutdown signal fired.
    ShutdownRequested,
    /// The shutdown gives the calls in flight at most this long, from now.
    ShutdownGrace(Duration),
    /// A connection's task ended.
    ConnectionEnded(ConnId),
    /// Another slot handed over a call (an inbox message). It counts as
    /// running here until [`HandedEnded`](Self::HandedEnded).
    Handed,
    /// A handed-over call this slot started has ended (here, or wherever
    /// it went on to).
    HandedEnded,
    /// Whether handlers of shielded services are running. They may run on
    /// after their connection ended, and the slot is done only once they
    /// have ended too.
    Shielded(bool),
    /// The deadline from [`SlotState::poll_timeout`] may have passed.
    Timer,
}

/// What the driver has to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// Serve the connection just accepted, as `ConnId`.
    Spawn(ConnId),
    /// Drop the connection just accepted: the server is shutting down.
    Reject,
    /// Close the connection just accepted: the slot serves its most
    /// connections already.
    Refuse,
    /// Tell every registered connection to GOAWAY.
    GoAwayAll,
    /// The shutdown's grace has passed: cancel every call still running.
    CancelCalls,
    /// Start the handed-over call.
    StartHanded,
    /// Answer the handed-over call as unavailable: this server is done.
    RefuseHanded,
    /// Every connection and handed call ended: the server returns.
    Finish,
}

/// Where the server is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Accepting,
    /// No more connections come; those open are served until they end.
    Exhausted,
    Draining,
    Done,
}

/// One slot's server state.
#[derive(Debug)]
pub(crate) struct SlotState {
    phase: Phase,
    connections: HashSet<ConnId>,
    /// The handed-over calls started and not ended yet.
    handed: usize,
    /// Handlers of shielded services are running.
    shielded: bool,
    /// The most connections served at once; `None` for no limit.
    max_connections: Option<usize>,
    next_id: u64,
    /// The delay after the last failed accept; zero after a success.
    delay: Duration,
    /// Accepting is paused until then.
    paused_until: Option<Instant>,
    /// Accepting failed for good.
    failed: bool,
    /// When the shutdown's grace ends, until the calls are cancelled.
    cancel_at: Option<Instant>,
}

impl Default for SlotState {
    fn default() -> Self {
        SlotState::new()
    }
}

impl SlotState {
    pub(crate) fn new() -> Self {
        SlotState {
            phase: Phase::Accepting,
            connections: HashSet::new(),
            handed: 0,
            shielded: false,
            max_connections: None,
            next_id: 0,
            delay: Duration::ZERO,
            paused_until: None,
            failed: false,
            cancel_at: None,
        }
    }

    /// Serves at most `max` connections at once, counting every registered
    /// one (handshaking and draining too); `None` for no limit.
    pub(crate) fn with_max_connections(mut self, max: Option<usize>) -> Self {
        self.max_connections = max;
        self
    }

    #[cfg(test)]
    pub(crate) fn phase(&self) -> Phase {
        self.phase
    }

    /// Whether the driver should be waiting on the listener now.
    pub(crate) fn wants_accept(&self) -> bool {
        self.phase == Phase::Accepting && self.paused_until.is_none()
    }

    /// The number of registered connections.
    #[cfg(test)]
    pub(crate) fn connections(&self) -> usize {
        self.connections.len()
    }

    /// Whether accepting failed for good (the server returns an error).
    pub(crate) fn failed(&self) -> bool {
        self.failed
    }

    /// The earliest time something is due, if anything is.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        match self.phase {
            Phase::Accepting => self.paused_until,
            Phase::Draining => self.cancel_at,
            Phase::Exhausted | Phase::Done => None,
        }
    }

    /// Feeds one event in, pushing what to do onto `out`.
    pub(crate) fn handle(&mut self, event: Event, now: Instant, out: &mut Vec<Action>) {
        match event {
            Event::Accepted => {
                if self.phase != Phase::Accepting {
                    out.push(Action::Reject);
                    return;
                }
                self.delay = Duration::ZERO;
                if self
                    .max_connections
                    .is_some_and(|max| self.connections.len() >= max)
                {
                    out.push(Action::Refuse);
                    return;
                }
                let id = ConnId(self.next_id);
                self.next_id += 1;
                self.connections.insert(id);
                out.push(Action::Spawn(id));
            }
            Event::AcceptFailed { temporary } => {
                if self.phase != Phase::Accepting {
                    return;
                }
                if !temporary {
                    self.failed = true;
                    return self.drain(out);
                }
                self.delay = if self.delay.is_zero() {
                    FIRST_ACCEPT_DELAY
                } else {
                    (self.delay * 2).min(MAX_ACCEPT_DELAY)
                };
                self.paused_until = Some(later(now, self.delay));
            }
            Event::IncomingEnded => {
                if self.phase == Phase::Accepting {
                    self.phase = Phase::Exhausted;
                    self.paused_until = None;
                    self.finish_if_empty(out);
                }
            }
            Event::ShutdownRequested => self.drain(out),
            Event::ShutdownGrace(grace) => {
                if self.phase == Phase::Draining {
                    let end = now + grace;
                    self.cancel_at = Some(self.cancel_at.map_or(end, |at| at.min(end)));
                }
            }
            Event::ConnectionEnded(id) => {
                let known = self.connections.remove(&id);
                debug_assert!(known, "{id:?} ended twice or was never spawned");
                self.finish_if_empty(out);
            }
            Event::Handed => {
                if self.phase == Phase::Done {
                    out.push(Action::RefuseHanded);
                } else {
                    self.handed += 1;
                    out.push(Action::StartHanded);
                }
            }
            Event::HandedEnded => {
                debug_assert!(self.handed > 0, "a handed call ended twice");
                self.handed = self.handed.saturating_sub(1);
                self.finish_if_empty(out);
            }
            Event::Shielded(running) => {
                self.shielded = running;
                self.finish_if_empty(out);
            }
            Event::Timer => {}
        }
        if let Some(until) = self.paused_until
            && now >= until
        {
            self.paused_until = None;
        }
        if let Some(at) = self.cancel_at
            && now >= at
        {
            self.cancel_at = None;
            out.push(Action::CancelCalls);
        }
    }

    fn drain(&mut self, out: &mut Vec<Action>) {
        if !matches!(self.phase, Phase::Accepting | Phase::Exhausted) {
            return;
        }
        self.phase = Phase::Draining;
        self.paused_until = None;
        out.push(Action::GoAwayAll);
        self.finish_if_empty(out);
    }

    fn finish_if_empty(&mut self, out: &mut Vec<Action>) {
        if matches!(self.phase, Phase::Draining | Phase::Exhausted)
            && self.connections.is_empty()
            && self.handed == 0
            && !self.shielded
        {
            self.phase = Phase::Done;
            self.cancel_at = None;
            out.push(Action::Finish);
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod default_tests;
