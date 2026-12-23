//! [`SlotsHandle`]: the running slots, for whoever started them.

use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use super::context::Boxes;
use super::mailbox::{Mailbox, MailboxRef, mailbox_ref};
use super::set::{Phase, Set, State, Stop};
use super::stats::SlotsStats;
use super::watching::Watching;
use crate::routing::SlotId;
use crate::rt;
use crate::transport::Error;

/// Marks the handle of [`Slots`](super::Slots).
#[derive(Debug)]
pub struct Many;

/// Marks the handle of one [`Slot`](super::Slot).
#[derive(Debug)]
pub struct One;

/// The handle of one [`Slot`](super::Slot): a [`SlotsHandle`] whose
/// `mailbox` takes no number.
pub type SlotHandle<M = ()> = SlotsHandle<M, One>;

/// How long the slots of a failed set get to see the stop: one that doesn't
/// has its thread blocked, and isn't waited for.
const NOTICE: Duration = Duration::from_secs(5);

/// The slots [`Slots::serve`](super::Slots::serve) or
/// [`Slot::serve`](super::Slot::serve) started.
///
/// Await it for their end: `Ok` once every slot ended, or the first error,
/// once the others have stopped too. `&mut handle` can be awaited as well,
/// to stop waiting and call [`shutdown`](Self::shutdown). Await it on a
/// compio runtime.
///
/// Dropping it shuts the slots down gracefully, without waiting for them.
///
/// `M` is the slots' [`Mailbox`]. `N` tells the handle of one
/// [`Slot`](super::Slot) ([`SlotHandle`]) from that of several; it is never
/// named.
#[must_use = "dropping the handle shuts the slots down; await it"]
pub struct SlotsHandle<M = (), N = Many> {
    set: Arc<Set>,
    stats: SlotsStats,
    boxes: Boxes,
    kind: PhantomData<fn() -> (M, N)>,
    watching: Watching,
    /// Once a slot failed: when to look for blocked slots.
    notice: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl<M, N> SlotsHandle<M, N> {
    pub(super) fn new(set: Arc<Set>, stats: SlotsStats, boxes: Boxes) -> Self {
        SlotsHandle {
            watching: Watching::new(set.clone()),
            set,
            stats,
            boxes,
            kind: PhantomData,
            notice: None,
        }
    }

    /// The slots `name` that couldn't start.
    pub(super) fn failed(name: &str, error: Error, boxes: Boxes) -> Self {
        let set = Arc::new(Set::new(Vec::new(), 0, &Boxes::default()));
        set.not_started(0, error);
        SlotsHandle::new(set, SlotsStats::new(name, &[]), boxes)
    }

    /// Completes once every server serves on every slot; at once if they
    /// all did, even if they stopped since.
    ///
    /// # Errors
    ///
    /// The error that stopped the slots before that, which awaiting the
    /// handle returns too; [`Error::Config`] if they ended without one.
    pub async fn ready(&self) -> Result<(), Error> {
        let mut watching = Watching::new(self.set.clone());
        poll_fn(|cx| {
            if !watching.changed(cx) {
                return Poll::Pending;
            }
            let state = self.set.lock();
            // First: they may have stopped, or failed, since.
            if state.open {
                return Poll::Ready(Ok(()));
            }
            if let Some(error) = &state.error {
                return Poll::Ready(Err(copy(error)));
            }
            if state.stop.is_some() {
                return Poll::Ready(Err(Error::Config(
                    "the slots stopped before all of them served".to_owned(),
                )));
            }
            Poll::Pending
        })
        .await
    }

    /// The addresses the servers listen on, in `add_server` order: with
    /// port 0, the port they got. Known once [`ready`](Self::ready). Listeners of the application's own
    /// ([`Server::listener`](crate::server::Server::listener)) aren't
    /// listed.
    pub fn local_addrs(&self) -> Vec<SocketAddr> {
        self.set.local_addrs()
    }

    /// A live view of what each slot is doing, which may outlive the
    /// handle.
    pub fn stats(&self) -> SlotsStats {
        self.stats.clone()
    }

    /// Starts a graceful shutdown. Returns at once; await the handle for the
    /// end.
    ///
    /// First [`Mailbox::on_shutdown`] runs on every slot. Then the servers
    /// stop in `add_server` order: each takes no more
    /// connections and finishes its calls, on every slot, before the next
    /// begins to. So add the server others depend on last. Then the
    /// mailboxes stop. A call that never ends holds up those after it, unless
    /// its server has a
    /// [`shutdown_grace`](crate::server::Server::shutdown_grace).
    ///
    /// (When a slot fails, all stop at once instead.)
    pub fn shutdown(&self) {
        self.set.shutdown(None);
    }

    /// As [`shutdown`](Self::shutdown), cancelling the calls still running
    /// after `grace`, whatever each server's
    /// [`shutdown_grace`](crate::server::Server::shutdown_grace) says. Each
    /// server gets it in its turn, and so do `on_shutdown` and the mailboxes.
    pub fn shutdown_with_grace(&self, grace: Duration) {
        self.set.shutdown(Some(grace));
    }
}

impl<M: Mailbox> SlotsHandle<M> {
    /// The mailbox of slot `id`, to [`mail`](MailboxRef::mail) it from
    /// outside the slots. It may be kept after the handle.
    pub fn mailbox(&self, id: impl Into<SlotId>) -> MailboxRef<M::Message> {
        mailbox_ref(&self.boxes, id.into(), None)
    }
}

impl<M: Mailbox> SlotHandle<M> {
    /// The slot's mailbox, to [`mail`](MailboxRef::mail) it from outside.
    /// It may be kept after the handle.
    pub fn mailbox(&self) -> MailboxRef<M::Message> {
        mailbox_ref(&self.boxes, SlotId::new(0), None)
    }
}

/// The slots of a failed set that haven't ended, if the thread of each is
/// blocked: none has seen the stop.
fn blocked(state: &State) -> Option<Vec<usize>> {
    let running: Vec<usize> = (0..state.phases.len())
        .filter(|&slot| !matches!(state.phases[slot], Phase::Ended))
        .collect();
    let blocked = running.iter().all(|&slot| !state.noticed[slot]);
    blocked.then_some(running)
}

impl<M, N> Future for SlotsHandle<M, N> {
    type Output = Result<(), Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut look = this.watching.changed(cx);
        let mut waited = false;
        if let Some(notice) = &mut this.notice
            && notice.as_mut().poll(cx).is_ready()
        {
            this.notice = None;
            (look, waited) = (true, true);
        }
        if !look {
            return Poll::Pending;
        }
        let state = this.set.lock();
        let failed = state.stop == Some(Stop::Failed);
        let mut done = state.ended();
        if !done
            && waited
            && let Some(blocked) = blocked(&state)
        {
            // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
            tracing::error!(
                "{} blocked, so not stopping: left behind",
                this.set.list(&blocked)
            );
            done = true;
        }
        let ended = done.then(|| match &state.error {
            Some(error) => Err(copy(error)),
            None if failed => Err(Error::Config("a slot never ran".to_owned())),
            None => Ok(()),
        });
        drop(state);
        if let Some(ended) = ended {
            // A slot left behind takes no more mail, and keeps no other set
            // off the bridge.
            for mailbox in this.boxes.closes.iter() {
                mailbox.close(true);
            }
            this.set.leave_bridge();
            return Poll::Ready(ended);
        }
        if failed && this.notice.is_none() {
            let mut notice: Pin<Box<dyn Future<Output = ()>>> = Box::pin(rt::sleep(NOTICE));
            let _ = notice.as_mut().poll(cx);
            this.notice = Some(notice);
        }
        Poll::Pending
    }
}

impl<M, N> Drop for SlotsHandle<M, N> {
    fn drop(&mut self) {
        self.set.shutdown(None);
    }
}

impl<M, N> fmt::Debug for SlotsHandle<M, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlotsHandle")
            .field("set", &self.set)
            .finish_non_exhaustive()
    }
}

/// `error` again, for each who asks: an I/O error keeps its kind, OS code
/// and message.
fn copy(error: &Error) -> Error {
    let io = |error: &io::Error| match error.raw_os_error() {
        Some(code) => io::Error::from_raw_os_error(code),
        None => io::Error::new(error.kind(), error.to_string()),
    };
    match error {
        Error::Bind { addr, source } => Error::Bind {
            addr: *addr,
            source: io(source),
        },
        Error::Accept(source) => Error::Accept(io(source)),
        Error::InvalidUri(message) => Error::InvalidUri(message.clone()),
        Error::Connect(status) => Error::Connect(status.clone()),
        #[cfg(feature = "tls")]
        Error::Tls(message) => Error::Tls(message.clone()),
        Error::Config(message) => Error::Config(message.clone()),
        Error::Io(source) => Error::Io(io(source)),
    }
}

#[cfg(test)]
mod tests;
