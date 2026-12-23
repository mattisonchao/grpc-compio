//! The accept gate, against an accept that queues a waker per pending poll,
//! as compio-quic's do.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::AtomicUsize;

use super::*;

/// A task that counts its wakes; the clones of its waker that others hold
/// show in its `Arc`'s count.
#[derive(Default)]
pub(crate) struct Task {
    wakes: AtomicUsize,
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
    }
}

impl Task {
    pub(crate) fn wakes(&self) -> usize {
        self.wakes.load(Ordering::Relaxed)
    }
}

/// How many clones of `task`'s waker others hold, besides `waker` itself.
pub(crate) fn held(task: &Arc<Task>) -> usize {
    Arc::strong_count(task) - 2
}

/// An accept as compio-quic's: each pending poll queues the caller's waker,
/// and an arrival wakes and drops them all.
#[derive(Default)]
struct Queue {
    ready: RefCell<Vec<u32>>,
    parked: RefCell<Vec<Waker>>,
}

impl Queue {
    fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<u32> {
        if let Some(item) = self.ready.borrow_mut().pop() {
            return Poll::Ready(item);
        }
        self.parked.borrow_mut().push(cx.waker().clone());
        Poll::Pending
    }

    fn arrive(&self, item: u32) {
        self.ready.borrow_mut().push(item);
        let parked = std::mem::take(&mut *self.parked.borrow_mut());
        for waker in parked {
            waker.wake();
        }
    }
}

/// Polled over and over while nothing arrives, as a task woken for other
/// work polls it, the accept holds one waker; an arrival still wakes the
/// task and is accepted on its next poll.
#[test]
fn an_accept_polled_while_nothing_comes_holds_one_waker() {
    let queue = Rc::new(Queue::default());
    let task = Arc::new(Task::default());
    let waker = Waker::from(task.clone());
    let mut cx = Context::from_waker(&waker);
    let mut gate = AcceptGate::default();
    for _ in 0..1000 {
        assert!(gate.poll(&mut cx, |cx| queue.poll_accept(cx)).is_pending());
    }
    assert_eq!(queue.parked.borrow().len(), 1, "one waker queued");
    assert_eq!(task.wakes(), 0);

    queue.arrive(7);
    assert_eq!(task.wakes(), 1, "the arrival wakes the task");
    assert_eq!(
        gate.poll(&mut cx, |cx| queue.poll_accept(cx)),
        Poll::Ready(7)
    );
    // After an accept the next poll goes through: more may be queued.
    queue.ready.borrow_mut().push(8);
    assert_eq!(
        gate.poll(&mut cx, |cx| queue.poll_accept(cx)),
        Poll::Ready(8)
    );
    for _ in 0..1000 {
        assert!(gate.poll(&mut cx, |cx| queue.poll_accept(cx)).is_pending());
    }
    assert_eq!(queue.parked.borrow().len(), 1, "one waker queued");
}

/// The arrival wakes the task that polled last, when another task took over
/// the accept.
#[test]
fn the_arrival_wakes_the_task_that_polled_last() {
    let queue = Queue::default();
    let (first, second) = (Arc::new(Task::default()), Arc::new(Task::default()));
    let mut gate = AcceptGate::default();
    let waker = Waker::from(first.clone());
    assert!(
        gate.poll(&mut Context::from_waker(&waker), |cx| queue.poll_accept(cx))
            .is_pending()
    );
    let waker = Waker::from(second.clone());
    assert!(
        gate.poll(&mut Context::from_waker(&waker), |cx| queue.poll_accept(cx))
            .is_pending()
    );
    queue.arrive(1);
    assert_eq!((first.wakes(), second.wakes()), (0, 1));
}

/// A wake that comes while the accept runs, before it returns pending,
/// makes the next poll go through.
#[test]
fn a_wake_during_the_poll_is_kept() {
    let task = Arc::new(Task::default());
    let waker = Waker::from(task.clone());
    let mut cx = Context::from_waker(&waker);
    let mut gate = AcceptGate::default();
    let polled = gate.poll(&mut cx, |cx| {
        cx.waker().wake_by_ref();
        Poll::<()>::Pending
    });
    assert!(polled.is_pending());
    assert_eq!(task.wakes(), 1);
    let mut polls = 0;
    let _ = gate.poll(&mut cx, |_| {
        polls += 1;
        Poll::<()>::Pending
    });
    assert_eq!(polls, 1, "woken, so polled again");
}
