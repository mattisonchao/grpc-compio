//! What a policy gets when it is built: a seed for its random choices, and
//! a waker to ask the channel to run it again.

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;
use std::task::{Context, Waker};

/// Asks the channel to run its policy again, from work the policy started
/// outside the channel (an RLS lookup, a timer of its own): cheap to clone,
/// and belongs to the channel's core.
///
/// A wake makes the channel's driver check the root policy's
/// [`poll_timeout`](super::LoadBalancer::poll_timeout) at once, and call
/// [`timer`](super::LoadBalancer::timer) if it is due. So a policy whose
/// work finished reports a deadline of the last time it was given (or
/// earlier) from `poll_timeout`, takes the result in `timer`, and wakes.
/// Parents pass both down to their children, as for any timer.
///
/// ```
/// use std::cell::Cell;
/// use std::rc::Rc;
/// use std::time::Instant;
///
/// use grpc_compio::client::lb::PolicyWaker;
///
/// /// The state a policy shares with its lookup task.
/// #[derive(Default)]
/// struct Lookup {
///     done: Cell<bool>,
/// }
///
/// let lookup = Rc::new(Lookup::default());
/// let waker = PolicyWaker::detached();
/// // In the lookup task, once the answer is in:
/// lookup.done.set(true);
/// waker.wake();
/// // In the policy: `poll_timeout` returns the last `now` it saw while
/// // `lookup.done` is set, and `timer` takes the answer.
/// let last_now = Instant::now();
/// let due = lookup.done.get().then_some(last_now);
/// assert_eq!(due, Some(last_now));
/// ```
#[derive(Clone, Default)]
pub struct PolicyWaker(Rc<WakeState>);

#[derive(Default)]
struct WakeState {
    woken: Cell<bool>,
    driver: Cell<Option<Waker>>,
}

impl PolicyWaker {
    /// A waker no channel listens to, for tests and for running policies
    /// outside a channel.
    pub fn detached() -> Self {
        Self::default()
    }

    /// Asks the channel to check its policy's `poll_timeout` now.
    pub fn wake(&self) {
        self.0.woken.set(true);
        if let Some(waker) = self.0.driver.take() {
            waker.wake();
        }
    }

    /// In the channel's driver: whether a wake came since the last call,
    /// and registers the driver for the next.
    pub(crate) fn poll_woken(&self, cx: &mut Context<'_>) -> bool {
        let registered = self.0.driver.take();
        let keep = match registered {
            Some(waker) if waker.will_wake(cx.waker()) => waker,
            _ => cx.waker().clone(),
        };
        self.0.driver.set(Some(keep));
        self.0.woken.replace(false)
    }
}

impl fmt::Debug for PolicyWaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PolicyWaker")
            .field("woken", &self.0.woken.get())
            .finish()
    }
}

/// What [`LbConfig::build`](super::LbConfig::build) gets: the policy's seed
/// and the channel's [`PolicyWaker`]. A parent builds each child with
/// [`with_seed`](Self::with_seed), so children share the waker.
#[derive(Clone, Debug)]
pub struct BuildContext {
    seed: u64,
    waker: PolicyWaker,
}

impl BuildContext {
    /// A context with `seed` and `waker`.
    pub fn new(seed: u64, waker: PolicyWaker) -> Self {
        BuildContext { seed, waker }
    }

    /// A context with `seed` and a [detached](PolicyWaker::detached) waker,
    /// for tests and for policies run outside a channel.
    pub fn detached(seed: u64) -> Self {
        Self::new(seed, PolicyWaker::detached())
    }

    /// The seed of the policy's random choices.
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// The channel's waker.
    pub fn waker(&self) -> &PolicyWaker {
        &self.waker
    }

    /// The same waker, with another seed: for a child.
    pub fn with_seed(&self, seed: u64) -> Self {
        Self::new(seed, self.waker.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use super::*;

    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_wake_reaches_the_registered_driver_once() {
        let waker = PolicyWaker::detached();
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let driver = Waker::from(count.clone());
        let mut cx = Context::from_waker(&driver);
        assert!(!waker.poll_woken(&mut cx));
        let clone = BuildContext::new(1, waker.clone()).with_seed(2);
        clone.waker().wake();
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert!(waker.poll_woken(&mut cx));
        assert!(!waker.poll_woken(&mut cx), "taken");
        // A wake with no driver registered is kept for the next poll.
        let lone = PolicyWaker::detached();
        lone.wake();
        assert!(lone.poll_woken(&mut cx));
    }
}
