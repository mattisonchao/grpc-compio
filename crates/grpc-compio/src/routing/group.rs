//! A group of cores, each with an inbox other cores can send work to.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};

use super::cores::CoreId;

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

    #[cfg(test)]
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
    pub(crate) fn new(cores: u32) -> Self {
        assert!(cores > 0, "a core group needs at least one core");
        let mailboxes = (0..cores)
            .map(|_| Mailbox {
                state: Mutex::new(MailState::default()),
                taken: AtomicBool::new(false),
                served: AtomicBool::new(false),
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
            state.waker.take()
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
            match &mut state.waker {
                Some(waker) => waker.clone_from(cx.waker()),
                None => state.waker = Some(cx.waker().clone()),
            }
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
mod tests {
    use super::*;

    #[test]
    fn send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        fn assert_send<T: Send>() {}
        assert_send_sync::<CoreGroup>();
        assert_send_sync::<CoreHandle>();
        assert_send::<Inbox>();
    }

    #[test]
    fn inbox_taken_once() {
        let group = CoreGroup::new(2);
        assert!(group.take_inbox(CoreId::new(1)).is_some());
        assert!(group.take_inbox(CoreId::new(1)).is_none());
        assert!(group.take_inbox(CoreId::new(0)).is_some());
    }

    #[test]
    fn a_core_is_claimed_once_until_released() {
        let group = CoreGroup::new(2);
        let (zero, one) = (CoreId::new(0), CoreId::new(1));
        assert!(!group.is_claimed(one));
        let claim = group.claim(one).expect("a free core");
        assert!(group.is_claimed(one));
        assert!(group.claim(one).is_none(), "held by the first claim");
        assert!(!group.is_claimed(zero), "other cores stay free");
        assert!(group.clone().claim(zero).is_some());
        drop(claim);
        assert!(!group.is_claimed(one));
        assert!(group.claim(one).is_some(), "free again once released");
    }

    #[test]
    fn queued_in_order_and_closed() {
        let group = CoreGroup::new(1);
        let mut inbox = group.take_inbox(CoreId::new(0)).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = group.handle(CoreId::new(0));
        for i in 0..3 {
            let tx = tx.clone();
            assert!(handle.send(move || tx.send(i).unwrap()).is_ok());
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
        assert!(handle.send(move || drop(held)).is_ok());
        assert_eq!(Arc::strong_count(&token), 2);
        drop(inbox);
        assert_eq!(Arc::strong_count(&token), 1, "queued job dropped");
        let job = handle.send(|| {}).unwrap_err();
        job();
    }

    #[cfg(not(compio_sim))]
    #[test]
    fn jobs_run_on_the_thread_draining_the_inbox() {
        let group = CoreGroup::new(2);
        let threads: Vec<_> = (0..2)
            .map(|core| {
                let inbox = group.take_inbox(CoreId::new(core)).unwrap();
                std::thread::Builder::new()
                    .name(format!("inbox-{core}"))
                    .spawn(move || crate::rt::block_on(inbox.run()))
                    .unwrap()
            })
            .collect();
        let (tx, rx) = std::sync::mpsc::channel();
        for core in [1, 0, 1] {
            let tx = tx.clone();
            group
                .handle(CoreId::new(core))
                .send(move || {
                    let thread = std::thread::current().name().map(str::to_owned);
                    tx.send((core, thread)).unwrap();
                })
                .unwrap_or_else(|_| panic!("the inbox is open"));
        }
        for _ in 0..3 {
            let (core, thread) = rx.recv().unwrap();
            assert_eq!(thread.as_deref(), Some(format!("inbox-{core}").as_str()));
        }
        group.close();
        for thread in threads {
            thread.join().unwrap();
        }
    }

    /// As above, on the two cores of a simulated process, which share one
    /// thread: the job reports the core it ran on.
    #[cfg(compio_sim)]
    #[test]
    fn jobs_run_on_the_core_draining_the_inbox() {
        use compio_sim::process;
        use std::cell::Cell;
        use std::rc::Rc;
        use std::time::Duration;
        crate::rt::test(|| async {
            let done = Rc::new(Cell::new(false));
            process::Builder::new("inboxes").cores(2).spawn({
                let done = done.clone();
                move || {
                    let done = done.clone();
                    async move {
                        let group = CoreGroup::new(2);
                        let cores: Vec<_> = (0..2)
                            .map(|core| {
                                let inbox = group.take_inbox(CoreId::new(core)).unwrap();
                                process::spawn_on_core(core as usize, inbox.run())
                            })
                            .collect();
                        let (tx, rx) = std::sync::mpsc::channel();
                        for core in [1, 0, 1] {
                            let tx = tx.clone();
                            group
                                .handle(CoreId::new(core))
                                .send(move || {
                                    tx.send((core, process::core_index())).unwrap();
                                })
                                .unwrap_or_else(|_| panic!("the inbox is open"));
                        }
                        let mut ran = 0;
                        while ran < 3 {
                            match rx.try_recv() {
                                Ok((core, on)) => {
                                    assert_eq!(on, Some(core as usize));
                                    ran += 1;
                                }
                                Err(_) => crate::rt::sleep(Duration::from_millis(1)).await,
                            }
                        }
                        group.close();
                        for core in cores {
                            core.await.unwrap();
                        }
                        done.set(true);
                    }
                }
            });
            while !done.get() {
                crate::rt::sleep(Duration::from_millis(1)).await;
            }
        });
    }

    #[test]
    #[should_panic]
    fn out_of_range_panics() {
        CoreGroup::new(2).handle(CoreId::new(2));
    }
}
