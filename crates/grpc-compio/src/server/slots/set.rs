//! What the slots of one [`Slots`](super::Slots) share: the start they make
//! together, the stop, and how they ended.

use std::fmt;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};
use std::time::Duration;

use super::bind::{self, Shape, Sockets};
use super::bridge::End;
use super::context::Boxes;
use super::watching::Watching;
use crate::rt;
use crate::transport::Error;

/// How long the others wait for a slot to start before each warning.
const WARN_EVERY: Duration = Duration::from_secs(10);

/// How long calls in flight get when a slot fails, on a server without a
/// [`shutdown_grace`](crate::server::Server::shutdown_grace): a call that
/// never ends must not hold the error back.
const FAILURE_GRACE: Duration = Duration::from_secs(10);

/// How the set stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stop {
    /// Asked to, with the grace that overrides the servers' own.
    Graceful(Option<Duration>),
    /// A slot failed.
    Failed,
}

/// Where a slot is.
#[derive(Debug)]
pub(super) enum Phase {
    /// It makes its mailbox and servers.
    Making,
    /// Its servers are made, and listen on these (`None`: on a listener of
    /// their own).
    Made(Vec<Option<Shape>>),
    /// Its servers' sockets are here for it to take.
    Bound(Vec<Option<Sockets>>),
    /// This many of its servers don't take hand-offs yet.
    Registering(usize),
    /// Its servers take hand-offs.
    Registered,
    /// Its servers have stopped.
    Stopped,
    /// Its thread is done.
    Ended,
}

/// The state shared by the slots' threads and the handle.
pub(super) struct Set {
    /// Bumped by every change, under the lock.
    pub(super) version: AtomicU64,
    /// Each slot's name, for messages.
    names: Vec<String>,
    /// Its side of a bridge, which it leaves as the last slot ends.
    bridge: Option<End>,
    /// The slots that haven't ended.
    left: AtomicUsize,
    state: Mutex<State>,
}

pub(super) struct State {
    pub(super) phases: Vec<Phase>,
    /// The slots whose thread has seen the stop.
    pub(super) noticed: Vec<bool>,
    /// Each server's address, once bound.
    addrs: Vec<Option<SocketAddr>>,
    /// Which servers have stopped, by slot, then by server.
    done: Vec<Vec<bool>>,
    /// The slots whose `on_shutdown` is done; those without a mailbox have
    /// none.
    pub(super) told: Vec<bool>,
    /// Every slot's servers took hand-offs: they accept.
    pub(super) open: bool,
    pub(super) stop: Option<Stop>,
    /// The first error.
    pub(super) error: Option<Error>,
    watchers: Vec<(u64, Waker)>,
    next_watcher: u64,
}

impl State {
    pub(super) fn ended(&self) -> bool {
        self.phases.iter().all(|p| matches!(p, Phase::Ended))
    }

    /// The servers of every slot have stopped.
    pub(super) fn stopped(&self) -> bool {
        let mut phases = self.phases.iter();
        phases.all(|p| matches!(p, Phase::Stopped | Phase::Ended))
    }

    /// Server `server` has stopped on every slot.
    fn server_stopped(&self, server: usize) -> bool {
        let mut slots = self.phases.iter().zip(&self.done);
        slots.all(|(phase, done)| done[server] || matches!(phase, Phase::Stopped | Phase::Ended))
    }

    /// Whether a graceful shutdown may stop servers: `on_shutdown` is done
    /// on every slot, or none runs, as no server accepted yet.
    pub(super) fn all_told(&self) -> bool {
        let mut slots = self.phases.iter().zip(&self.told);
        !self.open || slots.all(|(phase, told)| *told || matches!(phase, Phase::Ended))
    }

    fn registered(&self) -> bool {
        self.phases.iter().all(|p| {
            !matches!(
                p,
                Phase::Making | Phase::Made(_) | Phase::Bound(_) | Phase::Registering(_)
            )
        })
    }

    fn fail(&mut self, slot: &str, error: Error) {
        if self.error.is_none() {
            tracing::error!(slot, %error, "a slot failed: every slot stops");
            self.error = Some(error);
        }
        self.stop = Some(Stop::Failed);
    }

    /// Fails if slot `slot` serves something else than the slots before it.
    fn check_shapes(
        &self,
        slot: usize,
        mine: &[Option<Shape>],
        names: &[String],
    ) -> Result<(), Error> {
        let made = self.phases.iter().enumerate();
        let theirs = made.filter_map(|(other, phase)| match phase {
            Phase::Made(shapes) if other != slot => Some((other, shapes)),
            _ => None,
        });
        for (other, shapes) in theirs {
            for (server, (mine, theirs)) in mine.iter().zip(shapes).enumerate() {
                if mine != theirs {
                    return Err(Error::Config(format!(
                        "server {server} (in add_server order) serves {} on slot {}, but {} on \
                         slot {}: it must be the same on every slot",
                        bind::serves(mine),
                        names[slot],
                        bind::serves(theirs),
                        names[other],
                    )));
                }
            }
        }
        Ok(())
    }
}

impl Set {
    /// A set of the slots `names`, with `servers` servers each, and the
    /// mailboxes `boxes`.
    pub(super) fn new(names: Vec<String>, servers: usize, boxes: &Boxes) -> Self {
        let mailboxes = boxes.posts.is_some();
        Set {
            bridge: boxes.end.clone(),
            left: AtomicUsize::new(names.len()),
            version: AtomicU64::new(0),
            state: Mutex::new(State {
                phases: names.iter().map(|_| Phase::Making).collect(),
                noticed: vec![false; names.len()],
                addrs: vec![None; servers],
                done: vec![vec![false; servers]; names.len()],
                told: vec![!mailboxes; names.len()],
                open: false,
                stop: None,
                error: None,
                watchers: Vec::new(),
                next_watcher: 0,
            }),
            names,
        }
    }

    /// The name of slot `slot`, for messages.
    pub(super) fn name(&self, slot: usize) -> &str {
        &self.names[slot]
    }

    /// The names of `slots`, for messages: "slots api-0, api-2".
    pub(super) fn list(&self, slots: &[usize]) -> String {
        let names: Vec<&str> = slots.iter().map(|&slot| self.name(slot)).collect();
        let word = if slots.len() == 1 { "slot" } else { "slots" };
        format!("{word} {}", names.join(", "))
    }

    /// Reads the state.
    pub(super) fn lock(&self) -> MutexGuard<'_, State> {
        // Nothing panics under the lock.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Changes the state, and wakes everyone who watches it.
    pub(super) fn change<R>(&self, change: impl FnOnce(&mut State) -> R) -> R {
        let (result, wakers) = {
            let mut state = self.lock();
            let result = change(&mut state);
            state.open |= state.stop.is_none() && state.registered();
            self.version.fetch_add(1, Ordering::Release);
            let wakers: Vec<Waker> = state.watchers.iter().map(|(_, w)| w.clone()).collect();
            (result, wakers)
        };
        rt::wake_all(wakers);
        result
    }

    /// Wakes `waker` at every change, as watcher `key` if it has one; its
    /// key.
    pub(super) fn watch(&self, key: Option<u64>, waker: &Waker) -> u64 {
        let waker = rt::remote_waker(waker);
        let mut state = self.lock();
        match key.and_then(|key| state.watchers.iter_mut().find(|(k, _)| *k == key)) {
            Some((key, kept)) => {
                *kept = waker;
                *key
            }
            None => {
                let key = state.next_watcher;
                state.next_watcher += 1;
                state.watchers.push((key, waker));
                key
            }
        }
    }

    pub(super) fn unwatch(&self, key: u64) {
        self.lock().watchers.retain(|(k, _)| *k != key);
    }

    /// Completes with what `look` finds in the state, once it finds it.
    pub(super) async fn until<T>(
        self: &Arc<Self>,
        mut look: impl FnMut(&mut State) -> Option<T>,
    ) -> T {
        let mut watching = Watching::new(self.clone());
        poll_fn(|cx| {
            if !watching.changed(cx) {
                return Poll::Pending;
            }
            look(&mut self.lock()).map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }

    /// `work`, unless the set stops first.
    pub(super) async fn unless_stopped<T>(
        self: &Arc<Self>,
        work: impl Future<Output = T>,
    ) -> Option<T> {
        let mut stopped = pin!(self.until(|state| state.stop));
        let mut work = pin!(work);
        poll_fn(|cx| {
            if stopped.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            work.as_mut().poll(cx).map(Some)
        })
        .await
    }

    /// Slot `slot`'s servers are made, listening on `shapes`: waits for the
    /// other slots', then for this slot's sockets. The last slot to get
    /// here binds every address for all. `None` if the set stops first.
    pub(super) async fn sockets(
        self: &Arc<Self>,
        slot: usize,
        shapes: Vec<Option<Shape>>,
    ) -> Result<Option<Vec<Option<Sockets>>>, Error> {
        bind::check_ports(&shapes)?;
        let binds = self.change(|state| {
            state.check_shapes(slot, &shapes, &self.names)?;
            state.phases[slot] = Phase::Made(shapes.clone());
            let mut phases = state.phases.iter();
            Ok::<bool, Error>(phases.all(|p| matches!(p, Phase::Made(_))))
        })?;
        if binds {
            // Not under the lock: it makes system calls, and waits on the
            // slot's runtime for a held port.
            bind::wait_unheld(&shapes).await?;
            let bound = bind::bind_all(&shapes, self.names.len())?;
            self.change(|state| {
                state.addrs = bound.addrs;
                for (phase, sockets) in state.phases.iter_mut().zip(bound.per_slot) {
                    if matches!(phase, Phase::Made(_)) {
                        *phase = Phase::Bound(sockets);
                    } // coverage: unreachable (race: a slot stops while the last one binds)
                }
            });
        }
        let count = shapes.len();
        let bound = self.until(|state| {
            if state.stop.is_some() {
                return Some(None);
            }
            let phase = &mut state.phases[slot];
            if !matches!(phase, Phase::Bound(_)) {
                return None;
            }
            match std::mem::replace(phase, Phase::Registering(count)) {
                Phase::Bound(sockets) => Some(Some(sockets)),
                _ => None, // coverage: unreachable (just matched)
            }
        });
        let bound = self.warning(slot, bound).await;
        if count == 0 {
            // No server to register: the slot is.
            self.change(|state| {
                if matches!(state.phases[slot], Phase::Registering(0)) {
                    state.phases[slot] = Phase::Registered;
                }
            });
        }
        Ok(bound)
    }

    /// One more of slot `slot`'s servers takes hand-offs.
    pub(super) fn registered(&self, slot: usize) {
        self.change(|state| {
            let phase = &mut state.phases[slot];
            if let Phase::Registering(left) = phase {
                *left -= 1;
                if *left == 0 {
                    *phase = Phase::Registered;
                }
            } // coverage: unreachable (race: a slot fails while its servers register)
        });
    }

    /// Waits until the servers of every slot take hand-offs, or the set
    /// stops.
    pub(super) async fn opened(self: &Arc<Self>, slot: usize) {
        let opened = self.until(|state| (state.open || state.stop.is_some()).then_some(()));
        self.warning(slot, opened).await;
    }

    /// Completes when server `server` is to stop, with the grace that
    /// overrides its own, `own`. In a graceful stop that is once
    /// `on_shutdown` is done and the servers before it have stopped on every
    /// slot; unless no server accepted yet.
    pub(super) async fn stopping(
        self: Arc<Self>,
        server: usize,
        own: Option<Duration>,
    ) -> Option<Duration> {
        self.until(|state| match state.stop {
            Some(Stop::Graceful(grace)) => {
                let next = !state.open
                    || state.all_told() && (0..server).all(|before| state.server_stopped(before));
                next.then_some(grace)
            }
            Some(Stop::Failed) => Some(Some(own.unwrap_or(FAILURE_GRACE))),
            None => None,
        })
        .await
    }

    /// `wait`, a part of slot `slot`'s start, logging every [`WARN_EVERY`]
    /// which slots hold it up. One slot logs for all: the first that waits
    /// for others, or, if every slot is still busy, the first of those.
    pub(super) async fn warning<T>(&self, slot: usize, wait: impl Future<Output = T>) -> T {
        let mut wait = pin!(wait);
        let since = rt::now();
        loop {
            match rt::timeout(WARN_EVERY, wait.as_mut()).await {
                Ok(done) => return done,
                Err(_) => self.warn(slot, rt::now() - since), // coverage: unreachable (it takes 10 s; compio-sim runs it: a_slow_slot_is_waited_for_and_named)
            }
        }
    }

    fn warn(&self, slot: usize, waited: Duration) {
        let state = self.lock();
        let busy = |phase: &Phase| {
            matches!(
                phase,
                Phase::Making | Phase::Bound(_) | Phase::Registering(_)
            )
        };
        let (late, waiting): (Vec<usize>, Vec<usize>) =
            (0..self.names.len()).partition(|&slot| busy(&state.phases[slot]));
        let logs = waiting.first().or(late.first()) == Some(&slot);
        if logs && !late.is_empty() {
            // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
            tracing::warn!(
                "{} still starting after {waited:?}: its mailbox or add_server closure isn't \
                 done, and no slot serves before all can",
                self.list(&late),
            );
        }
    }

    /// Slot `index` couldn't start, nor will those after it.
    pub(super) fn not_started(&self, index: usize, error: Error) {
        // Slot `index` itself ended as its thread failed to start.
        self.leave(self.names.len().saturating_sub(index + 1));
        self.change(|state| {
            state.error.get_or_insert(error);
            state.stop = Some(Stop::Failed);
            for phase in &mut state.phases[index..] {
                *phase = Phase::Ended;
            }
        });
    }

    /// Slot `slot` failed: every slot stops.
    pub(super) fn fail(&self, slot: usize, error: Error) {
        self.change(|state| state.fail(&self.names[slot], error));
    }

    /// `slots` more slots end. The last ones free the set's side of its
    /// bridge, before anyone hears that the set ended.
    fn leave(&self, slots: usize) {
        if self.left.fetch_sub(slots, Ordering::AcqRel) == slots {
            self.leave_bridge();
        }
    }

    /// Lets another set take this one's side of its bridge.
    pub(super) fn leave_bridge(&self) {
        if let Some(bridge) = &self.bridge {
            bridge.leave();
        }
    }

    /// Slot `slot`'s thread is done; not `ran` if it never started.
    pub(super) fn end(&self, slot: usize, ran: bool) {
        self.leave(1);
        self.change(|state| {
            state.phases[slot] = Phase::Ended;
            // coverage: unreachable (os: a thread fails to start)
            if !ran {
                state.stop = Some(Stop::Failed);
            }
        });
    }

    /// Stops every server gracefully; only the first stop counts.
    pub(super) fn shutdown(&self, grace: Option<Duration>) {
        self.change(|state| {
            state.stop.get_or_insert(Stop::Graceful(grace));
        });
    }

    /// Slot `slot`'s server `server` has stopped.
    pub(super) fn server_done(&self, slot: usize, server: usize) {
        self.change(|state| state.done[slot][server] = true);
    }

    /// The addresses bound, in `add_server` order.
    pub(super) fn local_addrs(&self) -> Vec<SocketAddr> {
        self.lock().addrs.iter().flatten().copied().collect()
    }
}

impl fmt::Debug for Set {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock();
        f.debug_struct("Set")
            .field("names", &self.names)
            .field("phases", &state.phases)
            .field("addrs", &state.addrs)
            .field("stop", &state.stop)
            .field("error", &state.error)
            .finish()
    }
}

#[cfg(test)]
mod tests;
