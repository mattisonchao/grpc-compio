//! What a policy gets when it is built: a seed for its random choices, and
//! a waker to ask the channel to run it again.

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;
use std::task::{Context, Waker};
use std::time::Duration;

use super::OptionalLabels;
use crate::client::ChildChannelConfig;
use crate::client::owner::happy_eyeballs::CONNECTION_ATTEMPT_DELAY;
use crate::metrics::MetricsScope;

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

/// What [`LbConfig::build`](super::LbConfig::build) gets: the policy's seed,
/// the channel's [`PolicyWaker`], where the policy records its metrics
/// ([`MetricsScope`], with the channel's target), the locality the policy
/// balances within, if a parent named one, and the settings for the child
/// channels it makes ([`ChildChannelConfig`], gRFC A110). A parent builds each child
/// with [`with_seed`](Self::with_seed), so children share the rest.
#[derive(Clone, Debug)]
pub struct BuildContext {
    seed: u64,
    waker: PolicyWaker,
    metrics: MetricsScope,
    locality: Option<Rc<str>>,
    labels: OptionalLabels,
    /// pick_first's Happy Eyeballs connection attempt delay (the
    /// endpoint's `happy_eyeballs_delay`).
    attempt_delay: Duration,
    child_channels: Option<ChildChannelConfig>,
}

impl BuildContext {
    /// A context with `seed` and `waker`, recording no metrics.
    pub fn new(seed: u64, waker: PolicyWaker) -> Self {
        BuildContext {
            seed,
            waker,
            metrics: MetricsScope::disabled(),
            locality: None,
            labels: OptionalLabels::default(),
            attempt_delay: CONNECTION_ATTEMPT_DELAY,
            child_channels: None,
        }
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

    /// Where the policy records its metrics (gRFC A78).
    pub fn metrics(&self) -> &MetricsScope {
        &self.metrics
    }

    /// The locality the policy balances within, as gRFC A78's
    /// `grpc.lb.locality` label: `weighted_target` names each child's (see
    /// [`locality_label`](super::locality_label)). `None` outside one.
    pub fn locality(&self) -> Option<&str> {
        self.locality.as_deref()
    }

    /// The settings for the child channels the policy makes (as RLS's
    /// lookup channel): the channel's
    /// [`Endpoint::child_channel_config`](crate::client::Endpoint::child_channel_config).
    /// A policy opens each child channel from
    /// [`ChildChannelConfig::endpoint`] when it is set. `None` outside a
    /// channel that has one.
    pub fn child_channels(&self) -> Option<&ChildChannelConfig> {
        self.child_channels.as_ref()
    }

    /// The same waker, metrics, locality and labels, with another seed: for
    /// a child.
    pub fn with_seed(&self, seed: u64) -> Self {
        BuildContext {
            seed,
            ..self.clone()
        }
    }

    /// This context recording metrics into `metrics`.
    pub fn with_metrics(mut self, metrics: MetricsScope) -> Self {
        self.metrics = metrics;
        self
    }

    /// This context with pick_first waiting `delay` between the attempts
    /// of a Happy Eyeballs pass.
    pub(crate) fn with_attempt_delay(mut self, delay: Duration) -> Self {
        self.attempt_delay = delay;
        self
    }

    /// How long pick_first waits between the attempts of a pass.
    pub(crate) fn attempt_delay(&self) -> Duration {
        self.attempt_delay
    }

    /// This context with `config` for the child channels the policy makes.
    pub fn with_child_channels(mut self, config: impl Into<Option<ChildChannelConfig>>) -> Self {
        self.child_channels = config.into();
        self
    }

    /// This context for a policy balancing within `locality`.
    pub fn with_locality(mut self, locality: impl Into<Rc<str>>) -> Self {
        self.locality = Some(locality.into());
        self
    }

    /// This context with the optional metric label `key` = `value`, which
    /// the policy and its children add to their metrics: `cds` sets gRFC
    /// A89's `grpc.lb.backend_service` to its cluster for
    /// `weighted_round_robin` and `outlier_detection`. Setting a key again
    /// replaces its value.
    pub fn with_label(mut self, key: &'static str, value: impl Into<Rc<str>>) -> Self {
        self.labels.set(key, value.into());
        self
    }

    /// The value of the optional metric label `key`, if a parent set it
    /// ([`with_label`](Self::with_label)).
    pub fn label(&self, key: &str) -> Option<&str> {
        self.labels.get(key)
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
