//! Load shedding: how much one slot has running, waiting and buffered, and
//! the status of a call it turns away for that.
//!
//! Every call that runs on the slot holds a [`Running`] mark, and every call
//! waiting in a connection's queue a [`Waiting`] mark, for as long as it
//! does. The request bytes a running call holds for its handler count in
//! its [`Buffered`] mark, which grows as they arrive and shrinks as the
//! handler takes them. They count on the slot's [`SlotLoad`], which turns
//! new calls away past the [`LoadShed`] limits.
//!
//! The counts are `Cell`s that the marks of many tasks on the one slot
//! change. That bends the one-writer rule for counters, on purpose:
//! admitting a call must answer at once, before the call starts, and
//! sending each start and end to an owner task instead would put a command
//! on every call's path and still answer late. A mark changes its count
//! when made, when dropped and (a [`Buffered`] one) as its call's bytes
//! come and go, never holds a borrow, and never leaves the slot (`Rc`,
//! `!Send`): no atomics, no locks.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use crate::Status;
use crate::metadata::MetadataValue;

/// The metadata key of gRFC A6's server pushback.
const PUSHBACK: &str = "grpc-retry-pushback-ms";

/// Why a call is shed, or fails, past the memory budget.
const OVER_BUDGET: &str = "request messages past this server slot's memory budget";

/// When a slot sheds load: turns new calls away at once with
/// `RESOURCE_EXHAUSTED` instead of taking on more than it can serve. Set
/// with [`Server::load_shed`](crate::server::Server::load_shed).
///
/// Every limit is per slot, like everything a slot serves, and off unless
/// set:
///
/// - [`concurrency_limit`](Self::concurrency_limit): the most calls running at once on the
///   slot, whichever connection or slot they came from.
/// - [`queue_limit`](Self::queue_limit): the most calls waiting,
///   over all of the slot's connections, behind
///   [`concurrency_limit_per_connection`](crate::server::Server::concurrency_limit_per_connection).
/// - [`max_buffered_bytes`](Self::max_buffered_bytes): a memory budget, the
///   most request bytes the slot's calls hold for their handlers.
/// - [`retry_pushback`](Self::retry_pushback): tells clients when to try
///   again, in gRFC A6's `grpc-retry-pushback-ms` trailer.
///
/// ```
/// use std::time::Duration;
/// use grpc_compio::server::{LoadShed, Server};
///
/// let server = Server::builder()
///     .concurrency_limit_per_connection(64)
///     .load_shed(
///         LoadShed::new()
///             .concurrency_limit(1000)
///             .queue_limit(500)
///             .max_buffered_bytes(64 << 20)
///             .retry_pushback(Duration::from_millis(100)),
///     );
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LoadShed {
    concurrency_limit: Option<usize>,
    queue_limit: Option<usize>,
    max_buffered_bytes: Option<usize>,
    pushback: Option<Duration>,
}

impl LoadShed {
    /// No limits: nothing is shed.
    pub fn new() -> Self {
        LoadShed::default()
    }

    /// Sheds a new call while `max` calls run on the slot. A call runs from
    /// when its handler starts until its status went out; a call the slot
    /// answers at once (an unknown method, a refused one) doesn't count.
    /// The handler of a shielded service counts until it ends, also after
    /// its caller has gone ([`Service::is_shielded`](super::Service::is_shielded)).
    pub fn concurrency_limit(mut self, max: impl Into<Option<usize>>) -> Self {
        self.concurrency_limit = max.into();
        self
    }

    /// Sheds a new call that would wait while `max` calls already wait on
    /// the slot's connections. Calls wait only behind
    /// [`concurrency_limit_per_connection`](crate::server::Server::concurrency_limit_per_connection).
    pub fn queue_limit(mut self, max: impl Into<Option<usize>>) -> Self {
        self.queue_limit = max.into();
        self
    }

    /// A memory budget for request messages: the most bytes the slot's
    /// calls hold, received and not yet taken by their handlers.
    ///
    /// What counts is what the server has read from the transport and
    /// keeps for a handler: the message the handler waits for, as it
    /// arrives, and messages it hasn't asked for yet. Bytes the transport
    /// still holds don't count: HTTP/2 and HTTP/3 flow control bound those,
    /// and leaving them there holds the client back. A message stops
    /// counting once the handler takes it, and a call's bytes once it
    /// ends, fails or is reset.
    ///
    /// Past the budget:
    ///
    /// - A new call is shed while the slot holds `max` bytes or more, before
    ///   its handler runs, as the other limits shed.
    /// - A running call fails when a message that doesn't fit starts
    ///   arriving: the slot's bytes plus the part of the message still to
    ///   come would pass `max`. Each message is checked once, as soon as its
    ///   5-byte prefix announces its length, so a large message fails before
    ///   it arrives; a message that arrived whole is always handed over,
    ///   which frees its bytes. The handler's next read fails, and the call
    ///   ends `RESOURCE_EXHAUSTED`, with the pushback if set.
    ///
    /// Messages that start together may each fit, so a slot can briefly
    /// hold more than `max`; it then sheds new calls and fails the next
    /// message that starts, until handlers take enough. As gRPC C++, which
    /// turns new calls away while its resource quota is under memory
    /// pressure. `0` sheds every call. Default: no budget.
    pub fn max_buffered_bytes(mut self, max: impl Into<Option<usize>>) -> Self {
        self.max_buffered_bytes = max.into();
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

/// One slot's running and waiting calls, the request bytes they hold, and
/// its limits.
#[derive(Debug, Default)]
pub(crate) struct SlotLoad {
    limits: LoadShed,
    running: Cell<usize>,
    waiting: Cell<usize>,
    buffered: Cell<usize>,
}

/// A call running on the slot, for as long as this lives.
#[derive(Debug)]
pub(crate) struct Running(Rc<SlotLoad>);

/// A call waiting in a connection's queue, for as long as this lives.
#[derive(Debug)]
pub(crate) struct Waiting(Rc<SlotLoad>);

/// The request bytes one running call holds for its handler, counted on
/// its slot for as long as this lives.
#[derive(Debug)]
pub(crate) struct Buffered {
    load: Rc<SlotLoad>,
    bytes: usize,
}

impl SlotLoad {
    pub(crate) fn new(limits: LoadShed) -> Self {
        SlotLoad {
            limits,
            ..SlotLoad::default()
        }
    }

    /// Marks a new call running, or answers with the status to shed it
    /// with. `None` when nothing counts running calls.
    pub(crate) fn run(self: &Rc<Self>) -> Result<Option<Running>, Status> {
        let Some(max) = self.limits.concurrency_limit else {
            return Ok(None);
        };
        let running = self.running.get();
        if running >= max {
            return Err(self.shed("too many calls on this server slot"));
        }
        self.running.set(running + 1);
        Ok(Some(Running(self.clone())))
    }

    /// Marks a call waiting, or `None` when the slot has no room for one
    /// more.
    pub(crate) fn wait(self: &Rc<Self>) -> Option<Waiting> {
        let waiting = self.waiting.get();
        if self.limits.queue_limit.is_some_and(|max| waiting >= max) {
            return None;
        }
        self.waiting.set(waiting + 1);
        Some(Waiting(self.clone()))
    }

    /// Starts counting a new call's request bytes, or answers with the
    /// status to shed it with: the slot holds its budget or more. `None`
    /// when the slot has no budget.
    pub(crate) fn buffer(self: &Rc<Self>) -> Result<Option<Buffered>, Status> {
        let Some(max) = self.limits.max_buffered_bytes else {
            return Ok(None);
        };
        if self.buffered.get() >= max {
            return Err(self.shed(OVER_BUDGET));
        }
        Ok(Some(Buffered {
            load: self.clone(),
            bytes: 0,
        }))
    }

    /// Counts `bytes` already read on the budget, if the slot has one, for
    /// as long as the returned value lives. Unlike [`buffer`](Self::buffer)
    /// it sheds nothing: the bytes are here.
    pub(crate) fn hold(self: &Rc<Self>, bytes: usize) -> Option<Buffered> {
        self.limits.max_buffered_bytes?;
        let mut held = Buffered {
            load: self.clone(),
            bytes: 0,
        };
        held.set(bytes);
        Some(held)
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

    #[cfg(test)]
    pub(crate) fn buffered(&self) -> usize {
        self.buffered.get()
    }
}

impl Buffered {
    /// The call holds `bytes` now.
    pub(crate) fn set(&mut self, bytes: usize) {
        let total = &self.load.buffered;
        total.set(total.get().saturating_sub(self.bytes).saturating_add(bytes));
        self.bytes = bytes;
    }

    /// Whether a message of which `missing` bytes are still to come fits in
    /// the budget; if not, the status to fail its call with. A message here
    /// whole always fits.
    pub(crate) fn check(&self, missing: usize) -> Result<(), Status> {
        let max = self.load.limits.max_buffered_bytes.unwrap_or(usize::MAX);
        let after = self.load.buffered.get().saturating_add(missing);
        if missing > 0 && after > max {
            return Err(self.load.shed(OVER_BUDGET));
        }
        Ok(())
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

impl Drop for Buffered {
    fn drop(&mut self) {
        self.set(0);
    }
}

#[cfg(test)]
mod tests;
