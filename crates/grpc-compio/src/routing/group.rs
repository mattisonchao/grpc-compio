//! A group of cores, each with an inbox other cores can send work to.

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};

use super::placement::CoreId;

/// Work sent to a core. It runs on that core's runtime, so it may call
/// [`rt::spawn`](crate::rt::spawn) to start `!Send` tasks there.
pub type Job = Box<dyn FnOnce() + Send + 'static>;

/// `N` cores, each with an inbox, so one core can hand work to another.
///
/// The group doesn't start threads. Each core takes its [`Inbox`] with
/// [`take_inbox`](Self::take_inbox) and drains it on its own runtime,
/// usually with `rt::spawn(inbox.run())` next to its server. Any thread can
/// then send a core work through its [`CoreHandle`].
///
/// ```
/// # #[cfg(not(grpc_compio_sim))] {
/// use grpc_compio::routing::{CoreGroup, CoreId};
///
/// // One thread and one runtime per core, each draining its inbox.
/// let group = CoreGroup::new(2);
/// let threads: Vec<_> = group
///     .ids()
///     .map(|id| {
///         let inbox = group.take_inbox(id).unwrap();
///         std::thread::spawn(move || grpc_compio::rt::block_on(inbox.run()))
///     })
///     .collect();
///
/// let (tx, rx) = std::sync::mpsc::channel();
/// group
///     .handle(CoreId::new(1))
///     .send(move || tx.send("ran on core 1").unwrap())
///     .unwrap();
/// assert_eq!(rx.recv().unwrap(), "ran on core 1");
///
/// group.close();
/// for t in threads {
///     t.join().unwrap();
/// }
/// # }
/// ```
///
/// Under the deterministic runtime, the cores are tasks in one simulation:
/// spawn each `inbox.run()` with `rt::spawn`.
///
/// Cloning the group is cheap, and clones refer to the same cores. The group
/// is `Send + Sync`.
#[derive(Clone)]
pub struct CoreGroup {
    inner: Arc<Inner>,
}

struct Inner {
    mailboxes: Box<[Mailbox]>,
}

struct Mailbox {
    state: Mutex<MailState>,
    /// The [`Inbox`] has been taken.
    taken: AtomicBool,
    /// The port only this core listens on, or 0.
    port: AtomicU32,
}

#[derive(Default)]
struct MailState {
    jobs: VecDeque<Job>,
    /// The inbox's task, waiting for a job.
    waker: Option<Waker>,
    /// No more jobs are accepted.
    closed: bool,
}

impl Mailbox {
    fn lock(&self) -> MutexGuard<'_, MailState> {
        // A job never runs under the lock, so a poisoned lock holds
        // consistent state.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn close(&self) {
        let waker = {
            let mut state = self.lock();
            state.closed = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl CoreGroup {
    /// A group of `cores` cores.
    ///
    /// # Panics
    ///
    /// If `cores` is zero.
    pub fn new(cores: u32) -> Self {
        assert!(cores > 0, "a core group needs at least one core");
        let mailboxes = (0..cores)
            .map(|_| Mailbox {
                state: Mutex::new(MailState::default()),
                taken: AtomicBool::new(false),
                port: AtomicU32::new(0),
            })
            .collect();
        CoreGroup {
            inner: Arc::new(Inner { mailboxes }),
        }
    }

    /// The number of cores, `N`.
    pub fn len(&self) -> u32 {
        self.inner.mailboxes.len() as u32
    }

    /// Always false: a group has at least one core.
    pub fn is_empty(&self) -> bool {
        false
    }

    /// The ids of the cores, `0..N`.
    pub fn ids(&self) -> impl Iterator<Item = CoreId> + 'static {
        (0..self.len()).map(CoreId::new)
    }

    /// A handle for sending work to core `id`.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub fn handle(&self, id: CoreId) -> CoreHandle {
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
    pub fn take_inbox(&self, id: CoreId) -> Option<Inbox> {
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

    /// Closes every inbox: sends fail from now on, and each inbox's
    /// [`run`](Inbox::run) returns once it has run the jobs already queued.
    pub fn close(&self) {
        for mailbox in self.inner.mailboxes.iter() {
            mailbox.close();
        }
    }

    /// The port only core `id` listens on, if its server has one (see
    /// [`ListenerOptions::core_port`](crate::transport::ListenerOptions::core_port)).
    /// A client connecting there reaches that core directly.
    ///
    /// # Panics
    ///
    /// If `id` is not below [`len`](Self::len).
    pub fn core_port(&self, id: CoreId) -> Option<u16> {
        self.check(id);
        match self.inner.mailboxes[id.index()]
            .port
            .load(Ordering::Acquire)
        {
            0 => None,
            port => u16::try_from(port).ok(),
        }
    }

    /// Records the port only core `id` listens on; 0 when it stops.
    #[cfg(feature = "server")]
    pub(crate) fn set_core_port(&self, id: CoreId, port: u16) {
        self.check(id);
        self.inner.mailboxes[id.index()]
            .port
            .store(u32::from(port), Ordering::Release);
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

/// Sends work to one core of a [`CoreGroup`]. Cheap to clone, and `Send +
/// Sync`, so any core or thread can hold one.
#[derive(Clone)]
pub struct CoreHandle {
    inner: Arc<Inner>,
    id: CoreId,
}

impl CoreHandle {
    /// The core this handle sends to.
    pub fn id(&self) -> CoreId {
        self.id
    }

    /// Queues `job` to run on this core.
    ///
    /// Jobs from one sender run in the order they were sent. Fails, handing
    /// the job back, if the group was closed or the core's [`Inbox`] was
    /// dropped.
    pub fn send<F>(&self, job: F) -> Result<(), SendError>
    where
        F: FnOnce() + Send + 'static,
    {
        self.send_boxed(Box::new(job))
    }

    /// Queues an already boxed job, like [`send`](Self::send).
    pub fn send_boxed(&self, job: Job) -> Result<(), SendError> {
        let mailbox = &self.inner.mailboxes[self.id.index()];
        let waker = {
            let mut state = mailbox.lock();
            if state.closed {
                return Err(SendError(job));
            }
            state.jobs.push_back(job);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    /// Starts a task on this core: `make` runs there, and the future it
    /// returns is spawned on that core's runtime. The future need not be
    /// `Send`, so it can use the core's `Rc` state.
    ///
    /// The task is detached. Fails like [`send`](Self::send).
    pub fn spawn<F, Fut>(&self, make: F) -> Result<(), SendError>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        self.send(move || crate::rt::spawn(make()).detach())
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
pub struct Inbox {
    inner: Arc<Inner>,
    id: CoreId,
}

impl Inbox {
    /// The core this inbox belongs to.
    pub fn id(&self) -> CoreId {
        self.id
    }

    fn mailbox(&self) -> &Mailbox {
        &self.inner.mailboxes[self.id.index()]
    }

    /// Waits for the next job. `None` once the inbox is closed and empty.
    pub async fn recv(&mut self) -> Option<Job> {
        std::future::poll_fn(|cx| {
            let mut state = self.mailbox().lock();
            if let Some(job) = state.jobs.pop_front() {
                return Poll::Ready(Some(job));
            }
            if state.closed {
                return Poll::Ready(None);
            }
            match &mut state.waker {
                Some(waker) => waker.clone_from(cx.waker()),
                None => state.waker = Some(cx.waker().clone()),
            }
            Poll::Pending
        })
        .await
    }

    /// The next job, if one is queued.
    pub fn try_recv(&mut self) -> Option<Job> {
        self.mailbox().lock().jobs.pop_front()
    }

    /// Runs jobs as they arrive, until the group is closed and every queued
    /// job has run.
    pub async fn run(mut self) {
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

/// A job could not be queued because the core's inbox is closed. Holds the
/// job.
pub struct SendError(pub Job);

impl SendError {
    /// The job that was not sent.
    pub fn into_job(self) -> Job {
        self.0
    }
}

impl fmt::Debug for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SendError(..)")
    }
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the core's inbox is closed")
    }
}

impl std::error::Error for SendError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        fn assert_send<T: Send>() {}
        assert_send_sync::<CoreGroup>();
        assert_send_sync::<CoreHandle>();
        assert_send::<Inbox>();
        assert_send::<SendError>();
    }

    #[test]
    fn inbox_taken_once() {
        let group = CoreGroup::new(2);
        assert!(group.take_inbox(CoreId::new(1)).is_some());
        assert!(group.take_inbox(CoreId::new(1)).is_none());
        assert!(group.take_inbox(CoreId::new(0)).is_some());
    }

    #[test]
    fn queued_in_order_and_closed() {
        let group = CoreGroup::new(1);
        let mut inbox = group.take_inbox(CoreId::new(0)).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = group.handle(CoreId::new(0));
        for i in 0..3 {
            let tx = tx.clone();
            handle.send(move || tx.send(i).unwrap()).unwrap();
        }
        while let Some(job) = inbox.try_recv() {
            job();
        }
        assert_eq!(rx.try_iter().collect::<Vec<_>>(), [0, 1, 2]);
        group.close();
        assert!(handle.send(|| {}).is_err());
    }

    #[test]
    fn dropped_inbox_rejects_and_drops_jobs() {
        let group = CoreGroup::new(1);
        let inbox = group.take_inbox(CoreId::new(0)).unwrap();
        let handle = group.handle(CoreId::new(0));
        let token = Arc::new(());
        let held = token.clone();
        handle.send(move || drop(held)).unwrap();
        assert_eq!(Arc::strong_count(&token), 2);
        drop(inbox);
        assert_eq!(Arc::strong_count(&token), 1, "queued job dropped");
        let err = handle.send(|| {}).unwrap_err();
        (err.into_job())();
    }

    #[test]
    #[should_panic]
    fn out_of_range_panics() {
        CoreGroup::new(2).handle(CoreId::new(2));
    }
}
