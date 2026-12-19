//! Load shedding: how much one core has running and waiting, and the
//! status of a call it turns away for that.
//!
//! Every call that runs on the core holds a [`Running`] mark, and every call
//! waiting in a connection's queue a [`Waiting`] mark, for as long as it
//! does. They count on the core's [`CoreLoad`], which turns new calls away
//! past the [`LoadShed`] limits.
//!
//! The counts are two `Cell`s that the marks of many tasks on the one core
//! change. That bends the one-writer rule for counters, on purpose:
//! admitting a call must answer at once, before the call starts, and
//! sending each start and end to an owner task instead would put a command
//! on every call's path and still answer late. A mark changes its count
//! once when made and once when dropped, never holds a borrow, and never
//! leaves the core (`Rc`, `!Send`): no atomics, no locks.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use crate::Status;
use crate::metadata::MetadataValue;

/// The metadata key of gRFC A6's server pushback.
const PUSHBACK: &str = "grpc-retry-pushback-ms";

/// When a core sheds load: turns new calls away at once with
/// `RESOURCE_EXHAUSTED` instead of taking on more than it can serve. Set
/// with [`Server::load_shed`](crate::transport::Server::load_shed).
///
/// Every limit is per core, like everything a core serves, and off unless
/// set:
///
/// - [`max_calls`](Self::max_calls): the most calls running at once on the
///   core, whichever connection or core they came from.
/// - [`max_queued_calls`](Self::max_queued_calls): the most calls waiting,
///   over all of the core's connections, behind
///   [`concurrency_limit_per_connection`](crate::transport::Server::concurrency_limit_per_connection).
/// - [`retry_pushback`](Self::retry_pushback): tells clients when to try
///   again, in gRFC A6's `grpc-retry-pushback-ms` trailer.
///
/// ```
/// use std::time::Duration;
/// use grpc_compio::transport::{LoadShed, Server};
///
/// let server = Server::builder()
///     .concurrency_limit_per_connection(64)
///     .load_shed(
///         LoadShed::new()
///             .max_calls(1000)
///             .max_queued_calls(500)
///             .retry_pushback(Duration::from_millis(100)),
///     );
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LoadShed {
    max_calls: Option<usize>,
    max_queued_calls: Option<usize>,
    pushback: Option<Duration>,
}

impl LoadShed {
    /// No limits: nothing is shed.
    pub fn new() -> Self {
        LoadShed::default()
    }

    /// Sheds a new call while `max` calls run on the core. A call runs from
    /// when its handler starts until its status went out; a call the core
    /// answers at once (an unknown method, a refused one) doesn't count.
    pub fn max_calls(mut self, max: impl Into<Option<usize>>) -> Self {
        self.max_calls = max.into();
        self
    }

    /// Sheds a new call that would wait while `max` calls already wait on
    /// the core's connections. Calls wait only behind
    /// [`concurrency_limit_per_connection`](crate::transport::Server::concurrency_limit_per_connection).
    pub fn max_queued_calls(mut self, max: impl Into<Option<usize>>) -> Self {
        self.max_queued_calls = max.into();
        self
    }

    /// Asks the clients of shed calls to wait `delay` before they retry,
    /// with gRFC A6's `grpc-retry-pushback-ms` trailer. A client with a
    /// retry or hedging policy that lists `RESOURCE_EXHAUSTED` waits that
    /// long before its next attempt; other clients ignore it. Default: no
    /// pushback, as gRPC C++, which leaves retries to the policy's backoff.
    pub fn retry_pushback(mut self, delay: impl Into<Option<Duration>>) -> Self {
        self.pushback = delay.into();
        self
    }
}

/// One core's running and waiting calls, and its limits.
#[derive(Debug, Default)]
pub(crate) struct CoreLoad {
    limits: LoadShed,
    running: Cell<usize>,
    waiting: Cell<usize>,
}

/// A call running on the core, for as long as this lives.
#[derive(Debug)]
pub(crate) struct Running(Rc<CoreLoad>);

/// A call waiting in a connection's queue, for as long as this lives.
#[derive(Debug)]
pub(crate) struct Waiting(Rc<CoreLoad>);

impl CoreLoad {
    pub(crate) fn new(limits: LoadShed) -> Self {
        CoreLoad {
            limits,
            ..CoreLoad::default()
        }
    }

    /// Marks a new call running, or answers with the status to shed it
    /// with. `None` when nothing counts running calls.
    pub(crate) fn run(self: &Rc<Self>) -> Result<Option<Running>, Status> {
        let Some(max) = self.limits.max_calls else {
            return Ok(None);
        };
        let running = self.running.get();
        if running >= max {
            return Err(self.shed("too many calls on this server core"));
        }
        self.running.set(running + 1);
        Ok(Some(Running(self.clone())))
    }

    /// Marks a call waiting, or `None` when the core has no room for one
    /// more.
    pub(crate) fn wait(self: &Rc<Self>) -> Option<Waiting> {
        let waiting = self.waiting.get();
        if self
            .limits
            .max_queued_calls
            .is_some_and(|max| waiting >= max)
        {
            return None;
        }
        self.waiting.set(waiting + 1);
        Some(Waiting(self.clone()))
    }

    /// The status of a call shed for `why`.
    pub(crate) fn shed(&self, why: &str) -> Status {
        let mut status = Status::resource_exhausted(format!("server overloaded: {why}"));
        if let Some(pushback) = self.limits.pushback {
            let millis = u64::try_from(pushback.as_millis()).unwrap_or(u64::MAX);
            let value = MetadataValue::try_from(millis.to_string())
                .expect("a number is a valid metadata value");
            status.metadata_mut().insert(PUSHBACK, value);
        }
        status
    }

    #[cfg(test)]
    fn counts(&self) -> (usize, usize) {
        (self.running.get(), self.waiting.get())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let running = &self.0.running;
        running.set(running.get().saturating_sub(1));
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let waiting = &self.0.waiting;
        waiting.set(waiting.get().saturating_sub(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Code;

    #[test]
    fn running_calls_past_the_limit_are_shed() {
        let load = Rc::new(CoreLoad::new(LoadShed::new().max_calls(2)));
        let a = load.run().unwrap();
        let b = load.run().unwrap();
        let shed = load.run().unwrap_err();
        assert_eq!(shed.code(), Code::ResourceExhausted);
        assert!(shed.metadata().get(PUSHBACK).is_none());
        assert_eq!(load.counts(), (2, 0));
        drop(a);
        let c = load.run().unwrap();
        assert!(c.is_some());
        drop((b, c));
        assert_eq!(load.counts(), (0, 0));
    }

    #[test]
    fn nothing_counts_without_limits() {
        let load = Rc::new(CoreLoad::new(LoadShed::new()));
        for _ in 0..10 {
            assert!(load.run().unwrap().is_none());
        }
        let waiting: Vec<_> = (0..10).map(|_| load.wait().unwrap()).collect();
        assert_eq!(load.counts(), (0, 10));
        drop(waiting);
        assert_eq!(load.counts(), (0, 0));
    }

    #[test]
    fn waiting_calls_past_the_limit_find_no_room() {
        let load = Rc::new(CoreLoad::new(LoadShed::new().max_queued_calls(1)));
        let a = load.wait().unwrap();
        assert!(load.wait().is_none());
        drop(a);
        assert!(load.wait().is_some());
    }

    #[test]
    fn shed_calls_carry_the_pushback() {
        let load = CoreLoad::new(LoadShed::new().retry_pushback(Duration::from_millis(250)));
        let shed = load.shed("busy");
        assert_eq!(shed.code(), Code::ResourceExhausted);
        assert_eq!(shed.message(), "server overloaded: busy");
        assert_eq!(
            shed.metadata().get(PUSHBACK).unwrap().to_str().unwrap(),
            "250"
        );
    }
}
