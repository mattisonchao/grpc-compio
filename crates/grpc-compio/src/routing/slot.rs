//! [`Slot`]: one slot of a set, with the inboxes the slots of the set hand
//! each other work through.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;

use super::counters::SlotCounters;
use super::slots::SlotId;
use crate::rt::RemoteWaker;

/// Work sent to a slot. It runs on that slot's runtime, so it may call
/// [`rt::spawn`](crate::rt::spawn) to start `!Send` tasks there.
pub(crate) type Job = Box<dyn FnOnce() + Send + 'static>;

/// One slot of a set, numbered `0..count`: a compio runtime (one OS thread,
/// many tasks). Its state is only touched on its thread; other slots reach
/// it through its inbox, which [`run_inbox`](Self::run_inbox) drains there.
///
/// Cheap to clone, and `Send + Sync`: clones are the same slot.
#[derive(Clone)]
pub(crate) struct Slot {
    set: Arc<[Shared]>,
    id: SlotId,
}

/// What a slot shares with the others of its set.
struct Shared {
    /// The CPU it is pinned to, if it is.
    cpu: Option<usize>,
    inbox: Mutex<Inbox>,
    /// What it counts for per-slot metrics.
    counters: SlotCounters,
}

#[derive(Default)]
struct Inbox {
    jobs: VecDeque<Job>,
    /// The task that drains it, waiting for a job. Woken from other slots,
    /// so through its runtime's wake gate; kept across wakes, so a busy
    /// inbox doesn't make a new one for each job.
    waker: Option<RemoteWaker>,
    /// That task waits.
    parked: bool,
    /// The slot has ended: no more jobs are accepted.
    closed: bool,
}

impl Slot {
    /// A new set of slots, slot `i` on `cpus[i]`.
    pub(crate) fn set(cpus: &[Option<usize>]) -> Vec<Slot> {
        let shared = cpus.iter().map(|&cpu| Shared {
            cpu,
            inbox: Mutex::default(),
            counters: SlotCounters::default(),
        });
        let set: Arc<[Shared]> = shared.collect();
        let count = u32::try_from(set.len()).expect("fewer than 2^32 slots");
        let slot = |index| Slot {
            set: set.clone(),
            id: SlotId::new(index),
        };
        (0..count).map(slot).collect()
    }

    /// This slot's id.
    pub(crate) fn id(&self) -> SlotId {
        self.id
    }

    /// The number of slots in its set.
    pub(crate) fn count(&self) -> u32 {
        // `set` made sure it fits.
        self.set.len() as u32
    }

    /// The CPU it is pinned to, if it is.
    pub(crate) fn cpu(&self) -> Option<usize> {
        self.shared().cpu
    }

    /// Identifies its set: the same for every slot of it, different from any
    /// other set alive at the same time.
    pub(crate) fn set_id(&self) -> usize {
        self.set.as_ptr() as usize
    }

    /// Slot `id` of its set, if there is one.
    pub(crate) fn sibling(&self, id: SlotId) -> Option<Slot> {
        (id.get() < self.count()).then(|| Slot {
            set: self.set.clone(),
            id,
        })
    }

    pub(crate) fn counters(&self) -> &SlotCounters {
        &self.shared().counters
    }

    fn shared(&self) -> &Shared {
        &self.set[self.id.index()]
    }

    fn inbox(&self) -> MutexGuard<'_, Inbox> {
        // A job never runs under the lock, so a poisoned lock holds
        // consistent state.
        self.shared()
            .inbox
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Queues `job` to run on this slot, in the order of its sender. Fails,
    /// handing the job back, once the slot has ended; before it starts, the
    /// job waits.
    pub(crate) fn send(&self, job: impl FnOnce() + Send + 'static) -> Result<(), Job> {
        let waker = {
            let mut inbox = self.inbox();
            if inbox.closed {
                return Err(Box::new(job));
            }
            inbox.jobs.push_back(Box::new(job));
            if std::mem::take(&mut inbox.parked) {
                inbox.waker.as_ref().map(|waker| waker.waker().clone())
            } else {
                None
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    /// Runs the jobs sent to this slot as they arrive, on the slot, until
    /// its inbox is closed.
    pub(crate) async fn run_inbox(self) {
        while let Some(job) = std::future::poll_fn(|cx| self.poll_job(cx)).await {
            job();
        }
    }

    /// The next job; `None` once the inbox is closed.
    fn poll_job(&self, cx: &mut std::task::Context<'_>) -> Poll<Option<Job>> {
        let mut inbox = self.inbox();
        if let Some(job) = inbox.jobs.pop_front() {
            return Poll::Ready(Some(job));
        }
        if inbox.closed {
            return Poll::Ready(None);
        }
        RemoteWaker::store(&mut inbox.waker, cx.waker());
        inbox.parked = true;
        Poll::Pending
    }

    /// Closes the slot's inbox: sends fail from now on, and what is queued
    /// is dropped, which answers its callers.
    pub(crate) fn close_inbox(&self) {
        let (jobs, waker) = {
            let mut inbox = self.inbox();
            inbox.closed = true;
            (std::mem::take(&mut inbox.jobs), inbox.waker.take())
        };
        if let Some(waker) = waker {
            waker.waker().wake_by_ref();
        }
        // Outside the lock: a job's destructor may send.
        drop(jobs);
    }
}

impl fmt::Debug for Slot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slot")
            .field("id", &self.id)
            .field("count", &self.count())
            .field("cpu", &self.cpu())
            .finish()
    }
}

#[cfg(test)]
mod tests;
