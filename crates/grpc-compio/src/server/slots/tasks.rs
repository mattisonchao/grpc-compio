//! The tasks an application runs on a slot: see
//! [`SlotContext::spawn`](super::SlotContext::spawn).

use std::cell::{Cell, RefCell};
use std::future::{Future, pending, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::BoxError;
use crate::rt;

/// What a task runs.
type Work = Pin<Box<dyn Future<Output = Result<(), BoxError>>>>;

/// One spawned task.
struct Task {
    /// Shared with the runtime's task, which polls it. The slot drops it by
    /// itself: the runtime drops a cancelled task's only some time later,
    /// maybe after the slot has ended.
    work: Rc<RefCell<Work>>,
    handle: rt::JoinHandle<Result<(), BoxError>>,
}

/// A slot's spawned tasks, which the slot watches while it runs and cancels
/// once its servers have stopped.
#[derive(Default)]
pub(super) struct Tasks {
    running: RefCell<Vec<Task>>,
    /// The slot no longer runs tasks: one spawned now is dropped.
    closed: Cell<bool>,
    /// Polls the tasks again when one is added.
    waker: RefCell<Option<Waker>>,
}

/// How a task failed.
pub(super) enum Failed {
    Error(BoxError),
    Panicked,
}

impl Tasks {
    /// Runs `task` on this slot, unless the slot has stopped.
    pub(super) fn spawn(&self, task: impl Future<Output = Result<(), BoxError>> + 'static) {
        if self.closed.get() {
            return;
        }
        let work: Rc<RefCell<Work>> = Rc::new(RefCell::new(Box::pin(task)));
        let polled = work.clone();
        let handle = rt::spawn(poll_fn(move |cx| polled.borrow_mut().as_mut().poll(cx)));
        self.running.borrow_mut().push(Task { work, handle });
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    /// Ready with the first task that failed; one that ended with `Ok` is
    /// forgotten.
    pub(super) fn poll_failed(&self, cx: &mut Context<'_>) -> Poll<Failed> {
        self.waker.replace(Some(cx.waker().clone()));
        let mut running = self.running.borrow_mut();
        let mut at = 0;
        while at < running.len() {
            let Poll::Ready(ended) = Pin::new(&mut running[at].handle).poll(cx) else {
                at += 1;
                continue;
            };
            drop(running.swap_remove(at));
            match ended {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Poll::Ready(Failed::Error(error)),
                // The slot holds the handle, so nothing else cancels it.
                Err(_) => return Poll::Ready(Failed::Panicked),
            }
        }
        Poll::Pending
    }

    /// Cancels the tasks still running, which are dropped when this
    /// returns; those spawned from now on never run.
    pub(super) fn close(&self) {
        self.closed.set(true);
        // Outside the borrow: a task's drop may spawn.
        for Task { work, handle } in self.running.take() {
            drop(handle);
            let work = work.replace(Box::pin(pending()));
            drop(work);
        }
    }
}
