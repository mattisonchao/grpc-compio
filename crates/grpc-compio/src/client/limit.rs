//! A channel's own limits on its calls, as tonic's: at most so many in
//! flight ([`Endpoint::concurrency_limit`]) and so many started per period
//! ([`Endpoint::rate_limit`]). A call past either waits, in the order calls
//! came, until it may go or its deadline passes.
//!
//! Both are per channel (and its clones), on its one core: plain `Cell`s
//! and an `Rc`'d queue, no locks.
//!
//! [`Endpoint::concurrency_limit`]: super::Endpoint::concurrency_limit
//! [`Endpoint::rate_limit`]: super::Endpoint::rate_limit

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use super::ClientStream;
use crate::service::CallHook;
use crate::{Status, rt};

/// The limits of one channel; `None` where unset.
#[derive(Default)]
pub(crate) struct CallLimits {
    concurrency: Option<Rc<Concurrency>>,
    rate: Option<Rate>,
}

impl CallLimits {
    /// At most `concurrency` calls in flight, and `rate` calls started per
    /// period.
    pub(crate) fn new(concurrency: Option<usize>, rate: Option<(u64, Duration)>) -> Self {
        CallLimits {
            concurrency: concurrency.map(|max| Rc::new(Concurrency::new(max))),
            rate: rate.map(|(limit, per)| Rate::new(limit, per)),
        }
    }

    /// Whether neither limit is set, so calls never wait.
    pub(crate) fn is_empty(&self) -> bool {
        self.concurrency.is_none() && self.rate.is_none()
    }

    /// Waits until a call may start, if there are limits: see
    /// [`admit`](Self::admit). `deadline` gives the call's deadline, and is
    /// asked only when there are limits. Gives the call's place, for
    /// [`hold`] once the call is open; a call that fails to open gives it
    /// back by dropping it.
    pub(crate) async fn admit_if_any(
        &self,
        deadline: impl FnOnce() -> Option<Instant>,
    ) -> Result<Option<PermitHook>, Status> {
        if self.is_empty() {
            return Ok(None);
        }
        // Boxed: the wait (a queue place, a timer) would otherwise sit in
        // every call's future, and some callers keep that on the stack.
        Box::pin(self.admit(deadline())).await
    }

    /// Waits until a call may start: first for a place under the
    /// concurrency limit, then for the rate, as tonic stacks them. Gives
    /// the hook that holds the call's place until it ends. A call still
    /// waiting at its `deadline` fails `DeadlineExceeded`.
    pub(crate) async fn admit(
        &self,
        deadline: Option<Instant>,
    ) -> Result<Option<PermitHook>, Status> {
        let permit = match &self.concurrency {
            None => None,
            Some(limit) => Some(
                by(deadline, Acquire::new(limit))
                    .await
                    .ok_or_else(|| waited_out("concurrency limit"))?,
            ),
        };
        if let Some(rate) = &self.rate {
            // A call that waits out the rate gives its place back, by drop.
            rate.wait(deadline).await?;
        }
        Ok(permit.map(|permit| PermitHook(Cell::new(Some(permit)))))
    }
}

/// Has `stream` hold the call's `place` under the concurrency limit, if it
/// has one, until the call ends.
pub(crate) fn hold(stream: &ClientStream, place: Option<PermitHook>) {
    if let Some(place) = place {
        stream.hook(place);
    }
}

fn waited_out(limit: &str) -> Status {
    Status::deadline_exceeded(format!(
        "deadline exceeded while waiting for the channel's {limit}"
    ))
}

/// `future`'s output, or `None` once `deadline` passes first.
async fn by<F: Future>(deadline: Option<Instant>, future: F) -> Option<F::Output> {
    let mut future = pin!(future);
    let Some(deadline) = deadline else {
        return Some(future.await);
    };
    let mut timer = pin!(rt::sleep_until(deadline));
    poll_fn(|cx| {
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }
        timer.as_mut().poll(cx).map(|()| None)
    })
    .await
}

/// At most `max` calls in flight; the others queue, first come first
/// served.
struct Concurrency {
    max: usize,
    running: Cell<usize>,
    queue: RefCell<VecDeque<Rc<Waiter>>>,
}

/// A call waiting for a place.
#[derive(Default)]
struct Waiter {
    /// A call that ended handed its place to this one.
    granted: Cell<bool>,
    waker: Cell<Option<Waker>>,
}

impl Concurrency {
    fn new(max: usize) -> Self {
        Concurrency {
            max: max.max(1),
            running: Cell::new(0),
            queue: RefCell::new(VecDeque::new()),
        }
    }

    /// A place is free: the first waiting call takes it, or it goes back.
    fn release(&self) {
        let next = self.queue.borrow_mut().pop_front();
        match next {
            Some(waiter) => {
                waiter.granted.set(true);
                if let Some(waker) = waiter.waker.take() {
                    waker.wake();
                }
            }
            None => self.running.set(self.running.get() - 1),
        }
    }
}

/// A call's place under the concurrency limit, given back on drop.
struct Permit(Rc<Concurrency>);

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// Waits for a place under the concurrency limit.
struct Acquire<'a> {
    limit: &'a Rc<Concurrency>,
    /// Set once the call queues.
    waiter: Option<Rc<Waiter>>,
}

impl<'a> Acquire<'a> {
    fn new(limit: &'a Rc<Concurrency>) -> Self {
        Acquire {
            limit,
            waiter: None,
        }
    }
}

impl Future for Acquire<'_> {
    type Output = Permit;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Permit> {
        let limit = self.limit;
        match &self.waiter {
            None if limit.running.get() < limit.max && limit.queue.borrow().is_empty() => {
                limit.running.set(limit.running.get() + 1);
                Poll::Ready(Permit(limit.clone()))
            }
            None => {
                let waiter = Rc::new(Waiter::default());
                waiter.waker.set(Some(cx.waker().clone()));
                limit.queue.borrow_mut().push_back(waiter.clone());
                self.waiter = Some(waiter);
                Poll::Pending
            }
            Some(waiter) if waiter.granted.get() => {
                self.waiter = None;
                Poll::Ready(Permit(limit.clone()))
            }
            Some(waiter) => {
                waiter.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        }
    }
}

impl Drop for Acquire<'_> {
    /// A call that stops waiting leaves the queue, and passes on a place
    /// handed to it.
    fn drop(&mut self) {
        let Some(waiter) = self.waiter.take() else {
            return;
        };
        if waiter.granted.get() {
            self.limit.release();
        } else {
            self.limit
                .queue
                .borrow_mut()
                .retain(|queued| !Rc::ptr_eq(queued, &waiter));
        }
    }
}

/// Holds a call's place under the concurrency limit until the call ends.
pub(crate) struct PermitHook(Cell<Option<Permit>>);

impl CallHook for PermitHook {
    fn on_end(&self, _: &mut Status) {
        drop(self.0.take());
    }
}

/// At most `limit` calls start in each period of `per`, as tonic's rate
/// limit: a period starts with the first call after the last period ended.
/// A zero `per` limits nothing.
struct Rate {
    limit: u64,
    per: Duration,
    /// When the current period ends, and how many calls it has left.
    window: Cell<Option<(Instant, u64)>>,
}

impl Rate {
    fn new(limit: u64, per: Duration) -> Self {
        Rate {
            limit: limit.max(1),
            per,
            window: Cell::new(None),
        }
    }

    /// Waits for a place in a period, or fails once `deadline` passes.
    async fn wait(&self, deadline: Option<Instant>) -> Result<(), Status> {
        loop {
            let now = rt::now();
            let (end, left) = match self.window.get() {
                Some((end, left)) if now < end => (end, left),
                _ => (now + self.per, self.limit),
            };
            if left > 0 {
                self.window.set(Some((end, left - 1)));
                return Ok(());
            }
            self.window.set(Some((end, 0)));
            if deadline.is_some_and(|deadline| deadline < end) {
                by(deadline, std::future::pending::<()>()).await;
                return Err(waited_out("rate limit"));
            }
            rt::sleep_until(end).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Waker;

    fn poll<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn places_go_to_waiting_calls_in_order() {
        let limit = Rc::new(Concurrency::new(1));
        let Poll::Ready(first) = poll(&mut Acquire::new(&limit)) else {
            panic!("the first call waits");
        };
        let mut second = Acquire::new(&limit);
        let mut third = Acquire::new(&limit);
        assert!(poll(&mut second).is_pending());
        assert!(poll(&mut third).is_pending());
        assert!(poll(&mut second).is_pending());

        drop(first);
        assert!(poll(&mut third).is_pending(), "the second came first");
        let Poll::Ready(second_permit) = poll(&mut second) else {
            panic!("the second call has the place");
        };
        drop(second_permit);
        let Poll::Ready(third_permit) = poll(&mut third) else {
            panic!("the third call has the place");
        };
        drop(third_permit);
        assert_eq!(limit.running.get(), 0);
    }

    #[test]
    fn a_call_that_stops_waiting_leaves_or_passes_on() {
        let limit = Rc::new(Concurrency::new(0));
        assert_eq!(limit.max, 1);
        let Poll::Ready(first) = poll(&mut Acquire::new(&limit)) else {
            panic!("the first call waits");
        };
        let mut gone = Acquire::new(&limit);
        assert!(poll(&mut gone).is_pending());
        drop(gone);
        assert!(limit.queue.borrow().is_empty());

        // Granted but dropped before it took the place: the next call has it.
        let mut granted = Acquire::new(&limit);
        let mut next = Acquire::new(&limit);
        assert!(poll(&mut granted).is_pending());
        assert!(poll(&mut next).is_pending());
        drop(first);
        drop(granted);
        assert!(poll(&mut next).is_ready());
    }

    #[test]
    fn the_permit_hook_gives_the_place_back_at_the_end() {
        let limit = Rc::new(Concurrency::new(1));
        limit.running.set(1);
        let hook = PermitHook(Cell::new(Some(Permit(limit.clone()))));
        hook.on_end(&mut Status::ok(""));
        assert_eq!(limit.running.get(), 0);
        hook.on_end(&mut Status::ok(""));
        assert_eq!(limit.running.get(), 0);
    }

    #[test]
    fn no_limits_means_no_waiting() {
        assert!(CallLimits::default().is_empty());
        assert!(CallLimits::new(None, None).is_empty());
        assert!(!CallLimits::new(Some(1), None).is_empty());
        assert!(!CallLimits::new(None, Some((1, Duration::from_secs(1)))).is_empty());
        assert_eq!(Rate::new(0, Duration::from_secs(1)).limit, 1);
    }
}
