//! A group of slots, each with an inbox other slots can send work to.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;

use super::counters::SlotCounters;
use super::lane::Lane;
use super::slots::SlotId;

/// Work sent to a slot. It runs on that slot's runtime, so it may call
/// [`rt::spawn`](crate::rt::spawn) to start `!Send` tasks there.
pub(crate) type Job = Box<dyn FnOnce() + Send + 'static>;

/// `N` slots, each with an inbox, so one slot can hand work to another.
///
/// The group doesn't start threads. Each slot takes its [`Inbox`] with
/// [`take_inbox`](Self::take_inbox) and drains it on its own runtime,
/// usually with `rt::spawn(inbox.run())` next to its server. Any thread can
/// then send a slot work through its [`SlotHandle`]. A server that serves
/// as one of the slots ([`Slot`](super::Slot)) drains that slot's inbox.
///
/// Cloning the group is cheap, and clones refer to the same slots. The group
/// is `Send + Sync`.
#[derive(Clone)]
pub(crate) struct SlotGroup {
    inner: Arc<Inner>,
}

struct Inner {
    mailboxes: Box<[Mailbox]>,
    /// A slot of the group has had more than one server (lane) at once:
    /// from then on, work stays strictly on its lane, whatever servers
    /// stop later.
    several_lanes: AtomicBool,
}

struct Mailbox {
    state: Mutex<MailState>,
    /// The [`Inbox`] has been taken.
    taken: AtomicBool,
    /// The lanes servers serve this slot on (one [`SlotClaim`] alive for
    /// each), and the thread they serve it from.
    lanes: Mutex<Claims>,
    /// What the slot counts for per-slot metrics.
    counters: SlotCounters,
}

#[derive(Default)]
struct MailState {
    jobs: VecDeque<Job>,
    /// The inbox's task, waiting for a job. Woken from other slots, so
    /// through its runtime's wake gate; kept across wakes, so a busy
    /// inbox doesn't make a new one for each job.
    waker: Option<crate::rt::RemoteWaker>,
    /// The inbox's task waits for `waker`: the next job wakes it.
    parked: bool,
    /// No more jobs are accepted.
    closed: bool,
    /// Bumped each time the inbox is opened again, so an [`Inbox`] of an
    /// earlier opening, dropped late, leaves the current one alone.
    generation: u64,
}

impl Mailbox {
    fn lock(&self) -> MutexGuard<'_, MailState> {
        // A job never runs under the lock, so a poisoned lock holds
        // consistent state.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The lanes claimed on this slot.
    fn claimed(&self) -> MutexGuard<'_, Claims> {
        // Nothing panics under the lock: a poisoned lock holds a
        // consistent list.
        self.lanes.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn close(&self) {
        let waker = {
            let mut state = self.lock();
            state.closed = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.waker().wake_by_ref();
        }
    }
}

impl SlotGroup {
    /// A group of `slots` slots.
    ///
    /// # Panics
    ///
    /// If `slots` is zero.
    pub(crate) fn new(slots: u32) -> Self {
        assert!(slots > 0, "a slot group needs at least one slot");
        let mailboxes = (0..slots)
            .map(|_| Mailbox {
                state: Mutex::new(MailState::default()),
                taken: AtomicBool::new(false),
                lanes: Mutex::default(),
                counters: SlotCounters::default(),
            })
            .collect();
        SlotGroup {
            inner: Arc::new(Inner {
                mailboxes,
                several_lanes: AtomicBool::new(false),
            }),
        }
    }

    /// The number of slots, `N`.
    pub(crate) fn len(&self) -> u32 {
        self.inner.mailboxes.len() as u32
    }

    /// A handle for sending work to slot `id`.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn handle(&self, id: SlotId) -> SlotHandle {
        self.check(id);
        SlotHandle {
            inner: self.inner.clone(),
            id,
        }
    }

    /// Slot `id`'s inbox, for that slot to drain. `None` if it was taken
    /// already.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    #[cfg(test)]
    pub(crate) fn take_inbox(&self, id: SlotId) -> Option<Inbox> {
        self.check(id);
        let mailbox = &self.inner.mailboxes[id.index()];
        if mailbox.taken.swap(true, Ordering::AcqRel) {
            return None;
        }
        let generation = mailbox.lock().generation;
        Some(Inbox {
            inner: self.inner.clone(),
            id,
            generation,
        })
    }

    /// Slot `id`'s inbox, opened (again) for a slot that starts serving:
    /// sends are accepted from now on, whether or not the inbox was taken
    /// or closed before. An [`Inbox`] of an earlier opening, still around,
    /// no longer touches it.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn open_inbox(&self, id: SlotId) -> Inbox {
        self.check(id);
        let mailbox = &self.inner.mailboxes[id.index()];
        mailbox.taken.store(true, Ordering::Release);
        let generation = {
            let mut state = mailbox.lock();
            state.closed = false;
            state.generation += 1;
            state.waker = None;
            state.parked = false;
            state.generation
        };
        Inbox {
            inner: self.inner.clone(),
            id,
            generation,
        }
    }

    /// Slot `id`'s counters.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn counters(&self, id: SlotId) -> &SlotCounters {
        self.check(id);
        &self.inner.mailboxes[id.index()].counters
    }

    /// Claims slot `id`'s `lane` for one server: `None` while another
    /// server holds it. The claim ends when the returned value is dropped,
    /// and the lane can then be claimed again. Servers on different lanes
    /// of one slot each hold their own claim.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn claim(&self, id: SlotId, lane: Lane) -> Option<SlotClaim> {
        self.check(id);
        let mut claims = self.inner.mailboxes[id.index()].claimed();
        if claims.lanes.contains(&lane) || claims.elsewhere() {
            return None;
        }
        claims.lanes.push(lane);
        claims.thread = Some(std::thread::current().id());
        if claims.lanes.len() > 1 {
            self.inner.several_lanes.store(true, Ordering::Release);
        }
        Some(SlotClaim {
            inner: self.inner.clone(),
            id,
            lane,
        })
    }

    /// If a server holds slot `id`'s `lane` now.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn is_claimed(&self, id: SlotId, lane: Lane) -> bool {
        self.check(id);
        self.inner.mailboxes[id.index()]
            .claimed()
            .lanes
            .contains(&lane)
    }

    /// If servers serve slot `id` now from another thread than the calling
    /// one. A slot is served from one thread, which drains its inbox: a
    /// server there takes the slot's work, so all of them must run there.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn served_elsewhere(&self, id: SlotId) -> bool {
        self.check(id);
        self.inner.mailboxes[id.index()].claimed().elsewhere()
    }

    /// Whether work handed between slots may go to a slot's single server
    /// on another lane: only while no slot of the group has had more than
    /// one server at once. A group of single-server slots, each on its own
    /// port, hands off as before slots had lanes; once a slot has had
    /// several, every lane is strict for good, so servers stopping later
    /// can't open a way across ports.
    pub(crate) fn single_lane(&self) -> bool {
        !self.inner.several_lanes.load(Ordering::Acquire)
    }

    /// How many servers serve slot `id` now, one per lane.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    #[cfg(test)]
    pub(crate) fn servers(&self, id: SlotId) -> usize {
        self.check(id);
        self.inner.mailboxes[id.index()].claimed().lanes.len()
    }

    /// Closes slot `id`'s inbox, as [`close`](Self::close) does every one.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn close_inbox(&self, id: SlotId) {
        self.check(id);
        let mailbox = &self.inner.mailboxes[id.index()];
        mailbox.close();
        // Nobody drains them now: dropped, they answer their callers.
        let jobs = std::mem::take(&mut mailbox.lock().jobs);
        drop(jobs);
    }

    /// Closes every inbox: sends fail from now on, and each inbox's
    /// [`run`](Inbox::run) returns once it has run the jobs already queued.
    #[cfg(test)]
    pub(crate) fn close(&self) {
        for mailbox in self.inner.mailboxes.iter() {
            mailbox.close();
        }
    }

    /// Identifies the group: the same for every clone, different from any
    /// other group alive at the same time.
    #[cfg(feature = "server")]
    pub(crate) fn id(&self) -> usize {
        Arc::as_ptr(&self.inner) as usize
    }

    fn check(&self, id: SlotId) {
        assert!(
            id.get() < self.len(),
            "slot {id} is out of range (the group has {} slots)",
            self.len()
        );
    }
}

impl fmt::Debug for SlotGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlotGroup")
            .field("slots", &self.len())
            .finish()
    }
}

/// One server's hold on a slot of a [`SlotGroup`], from
/// [`SlotGroup::claim`], until dropped.
pub(crate) struct SlotClaim {
    inner: Arc<Inner>,
    id: SlotId,
    lane: Lane,
}

impl Drop for SlotClaim {
    fn drop(&mut self) {
        let mut claims = self.inner.mailboxes[self.id.index()].claimed();
        claims.lanes.retain(|&lane| lane != self.lane);
        if claims.lanes.is_empty() {
            claims.thread = None;
        }
    }
}

/// A slot's claims: its servers' lanes, and the thread they serve from.
#[derive(Debug, Default)]
struct Claims {
    lanes: Vec<Lane>,
    thread: Option<std::thread::ThreadId>,
}

impl Claims {
    /// The slot is served from another thread than the calling one.
    fn elsewhere(&self) -> bool {
        self.thread
            .is_some_and(|thread| thread != std::thread::current().id())
    }
}

/// Sends work to one slot of a [`SlotGroup`]. Cheap to clone, and `Send +
/// Sync`, so any slot or thread can hold one.
#[derive(Clone)]
pub(crate) struct SlotHandle {
    inner: Arc<Inner>,
    id: SlotId,
}

impl SlotHandle {
    /// Queues `job` to run on this slot.
    ///
    /// Jobs from one sender run in the order they were sent. Fails, handing
    /// the job back, if the group was closed or the slot's [`Inbox`] was
    /// dropped.
    pub(crate) fn send<F>(&self, job: F) -> Result<(), Job>
    where
        F: FnOnce() + Send + 'static,
    {
        self.send_boxed(Box::new(job))
    }

    /// Queues an already boxed job, like [`send`](Self::send).
    pub(crate) fn send_boxed(&self, job: Job) -> Result<(), Job> {
        let mailbox = &self.inner.mailboxes[self.id.index()];
        let waker = {
            let mut state = mailbox.lock();
            if state.closed {
                return Err(job);
            }
            state.jobs.push_back(job);
            if std::mem::take(&mut state.parked) {
                state.waker.as_ref().map(|waker| waker.waker().clone())
            } else {
                None
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }
}

impl fmt::Debug for SlotHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SlotHandle").field(&self.id).finish()
    }
}

/// One slot's queue of incoming jobs, drained on that slot.
///
/// Dropping the inbox closes it: later sends fail, and queued jobs are
/// dropped without running.
pub(crate) struct Inbox {
    inner: Arc<Inner>,
    id: SlotId,
    /// The opening this inbox belongs to.
    generation: u64,
}

impl Inbox {
    fn mailbox(&self) -> &Mailbox {
        &self.inner.mailboxes[self.id.index()]
    }

    /// Waits for the next job. `None` once the inbox is closed and empty.
    pub(crate) async fn recv(&mut self) -> Option<Job> {
        std::future::poll_fn(|cx| {
            let mut state = self.mailbox().lock();
            if let Some(job) = state.jobs.pop_front() {
                return Poll::Ready(Some(job));
            }
            if state.closed {
                return Poll::Ready(None);
            }
            crate::rt::RemoteWaker::store(&mut state.waker, cx.waker());
            state.parked = true;
            Poll::Pending
        })
        .await
    }

    /// The next job, if one is queued.
    #[cfg(test)]
    pub(crate) fn try_recv(&mut self) -> Option<Job> {
        self.mailbox().lock().jobs.pop_front()
    }

    /// Runs jobs as they arrive, until the group is closed and every queued
    /// job has run.
    pub(crate) async fn run(mut self) {
        while let Some(job) = self.recv().await {
            job();
        }
    }
}

impl Drop for Inbox {
    fn drop(&mut self) {
        let jobs = {
            let mut state = self.mailbox().lock();
            if state.generation != self.generation {
                // The inbox was opened again since: it isn't ours.
                return;
            }
            state.closed = true;
            state.waker = None;
            std::mem::take(&mut state.jobs)
        };
        // Drop the jobs outside the lock: their destructors may send.
        drop(jobs);
    }
}

impl fmt::Debug for Inbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Inbox").field(&self.id).finish()
    }
}

#[cfg(test)]
mod tests;
