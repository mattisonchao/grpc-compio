//! A core's shutdown grace, as its calls and connections see it.
//!
//! When a shutdown starts, the core notes the grace it gives the calls in
//! flight ([`CallStop::start`]); its connections read it to bound how long
//! they stay open. Once the grace has passed, the core cancels the calls
//! still running ([`CallStop::cancel`]): each call watches for that.

use std::cell::Cell;
use std::time::Duration;

use super::shutdown::{Shutdown, Watch};

/// How a shutdown ends the calls of one core.
#[derive(Debug, Default)]
pub(crate) struct CallStop {
    /// The grace of the shutdown under way, once it has one.
    grace: Cell<Option<Duration>>,
    /// Fires once the grace has passed.
    cancel: Shutdown,
}

impl CallStop {
    /// The shutdown started, giving the calls in flight `grace` (`None`:
    /// as long as they need). Started twice (HTTP/2 and HTTP/3 share a
    /// core), the shorter grace wins.
    pub(crate) fn start(&self, grace: Option<Duration>) {
        let shorter = match (self.grace.get(), grace) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.grace.set(shorter);
    }

    /// The grace of the shutdown under way, if it has one.
    pub(crate) fn grace(&self) -> Option<Duration> {
        self.grace.get()
    }

    /// A call's watch: fired once the call must be cancelled.
    pub(crate) fn watch(&self) -> Watch {
        self.cancel.watch()
    }

    /// Cancels every call still running, and any that starts later.
    pub(crate) fn cancel(&self) {
        self.cancel.fire();
    }
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Waker};

    use super::*;

    #[test]
    fn the_shorter_grace_wins_and_cancel_reaches_every_call() {
        let stop = CallStop::default();
        assert_eq!(stop.grace(), None);
        stop.start(None);
        assert_eq!(stop.grace(), None);
        stop.start(Some(Duration::from_secs(5)));
        stop.start(Some(Duration::from_secs(2)));
        stop.start(Some(Duration::from_secs(3)));
        stop.start(None);
        assert_eq!(stop.grace(), Some(Duration::from_secs(2)));
        let mut cx = Context::from_waker(Waker::noop());
        let call = stop.watch();
        assert!(call.poll_fired(&mut cx).is_pending());
        stop.cancel();
        assert!(call.poll_fired(&mut cx).is_ready());
        assert!(stop.watch().poll_fired(&mut cx).is_ready());
    }
}
