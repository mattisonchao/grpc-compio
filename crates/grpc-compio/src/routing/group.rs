//! A group of cores, each with an inbox other cores can send work to.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;

use super::cores::CoreId;
use super::counters::CoreCounters;

/// Work sent to a core. It runs on that core's runtime, so it may call
/// [`rt::spawn`](crate::rt::spawn) to start `!Send` tasks there.
pub(crate) type Job = Box<dyn FnOnce() + Send + 'static>;

/// `N` cores, each with an inbox, so one core can hand work to another.
///
/// The group doesn't start threads. Each core takes its [`Inbox`] with
/// [`take_inbox`](Self::take_inbox) and drains it on its own runtime,
/// usually with `rt::spawn(inbox.run())` next to its server. Any thread can
/// then send a core work through its [`CoreHandle`]. A server that serves
/// as one of the cores ([`Core`](super::Core)) drains that core's inbox.
///
/// Cloning the group is cheap, and clones refer to the same cores. The group
/// is `Send + Sync`.
#[derive(Clone)]
pub(crate) struct CoreGroup {
    inner: Arc<Inner>,
}

struct Inner {
    mailboxes: Box<[Mailbox]>,
}

struct Mailbox {
    state: Mutex<MailState>,
    /// The [`Inbox`] has been taken.
    taken: AtomicBool,
    /// A server serves as this core: a [`CoreClaim`] is alive.
    served: AtomicBool,
    /// What the core counts for per-core metrics.
    counters: CoreCounters,
}

#[derive(Default)]
struct MailState {
    jobs: VecDeque<Job>,
    /// The inbox's task, waiting for a job. Woken from other cores, so
    /// through its runtime's wake gate; kept across wakes, so a busy
    /// inbox doesn't make a new one for each job.
    waker: Option<crate::rt::RemoteWaker>,
    /// The inbox's task waits for `waker`: the next job wakes it.
    parked: bool,
    /// No more jobs are accepted.
    closed: bool,
}

impl Mailbox {
    fn lock(&self) -> MutexGuard<'_, MailState> {
        // A job never runs under the lock, so a poisoned lock holds
        // consistent state.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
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

impl CoreGroup {
    /// A group of `cores` cores.
    ///
    /// # Panics
    ///
    /// If `cores` is zero.
    pub(crate) fn new(cores: u32) -> Self {
        assert!(cores > 0, "a core group needs at least one core");
        let mailboxes = (0..cores)
            .map(|_| Mailbox {
                state: Mutex::new(MailState::default()),
                taken: AtomicBool::new(false),
                served: AtomicBool::new(false),
                counters: CoreCounters::default(),
            })
            .collect();
        CoreGroup {
            inner: Arc::new(Inner { mailboxes }),
        }
    }

    /// The number of cores, `N`.
    pub(crate) fn len(&self) -> u32 {
        self.inner.mailboxes.len() as u32
    }

    /// A handle for sending work to core `id`.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn handle(&self, id: CoreId) -> CoreHandle {
        self.check(id);
        CoreHandle {
            inner: self.inner.clone(),
            id,
        }
    }

    /// Core `id`'s inbox, for that core to drain. `None` if it was taken
    /// already.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn take_inbox(&self, id: CoreId) -> Option<Inbox> {
        self.check(id);
        let mailbox = &self.inner.mailboxes[id.index()];
        if mailbox.taken.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(Inbox {
            inner: self.inner.clone(),
            id,
        })
    }

    /// Core `id`'s counters.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn counters(&self, id: CoreId) -> &CoreCounters {
        self.check(id);
        &self.inner.mailboxes[id.index()].counters
    }

    /// Claims core `id` for one server: `None` while another server holds
    /// it. The claim ends when the returned value is dropped, and the core
    /// can then be claimed again.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn claim(&self, id: CoreId) -> Option<CoreClaim> {
        self.check(id);
        let mailbox = &self.inner.mailboxes[id.index()];
        if mailbox.served.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(CoreClaim {
            inner: self.inner.clone(),
            id,
        })
    }

    /// If a server holds core `id`'s claim now.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub(crate) fn is_claimed(&self, id: CoreId) -> bool {
        self.check(id);
        self.inner.mailboxes[id.index()]
            .served
            .load(Ordering::Acquire)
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

    fn check(&self, id: CoreId) {
        assert!(
            id.get() < self.len(),
            "core {id} is out of range (the group has {} cores)",
            self.len()
        );
    }
}

impl fmt::Debug for CoreGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoreGroup")
            .field("cores", &self.len())
            .finish()
    }
}

/// One server's hold on a core of a [`CoreGroup`], from
/// [`CoreGroup::claim`], until dropped.
pub(crate) struct CoreClaim {
    inner: Arc<Inner>,
    id: CoreId,
}

impl Drop for CoreClaim {
    fn drop(&mut self) {
        self.inner.mailboxes[self.id.index()]
            .served
            .store(false, Ordering::Release);
    }
}

/// Sends work to one core of a [`CoreGroup`]. Cheap to clone, and `Send +
/// Sync`, so any core or thread can hold one.
#[derive(Clone)]
pub(crate) struct CoreHandle {
    inner: Arc<Inner>,
    id: CoreId,
}

impl CoreHandle {
    /// Queues `job` to run on this core.
    ///
    /// Jobs from one sender run in the order they were sent. Fails, handing
    /// the job back, if the group was closed or the core's [`Inbox`] was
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

impl fmt::Debug for CoreHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CoreHandle").field(&self.id).finish()
    }
}

/// One core's queue of incoming jobs, drained on that core.
///
/// Dropping the inbox closes it: later sends fail, and queued jobs are
/// dropped without running.
pub(crate) struct Inbox {
    inner: Arc<Inner>,
    id: CoreId,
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
