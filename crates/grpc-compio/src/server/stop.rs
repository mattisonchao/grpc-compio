//! A slot's shutdown grace, as its calls and connections see it.
//!
//! When a shutdown starts, the slot notes the grace it gives the calls in
//! flight ([`CallStop::start`]); its connections read it to bound how long
//! they stay open, and the response streams that end on shutdown
//! ([`EndOnShutdown`]) end then. Once the grace has passed, the slot cancels
//! the calls still running ([`CallStop::cancel`]): each call watches for
//! that.
//!
//! The handlers of shielded services may run on after their connection is
//! gone, so they are counted here too, and the slot serves until they end.

use std::cell::Cell;
use std::task::{Context, Poll};
use std::time::Duration;

use super::shutdown::{Shutdown, Watch};
use crate::Status;

/// How a shutdown ends the calls of one slot.
#[derive(Debug, Default)]
pub(crate) struct CallStop {
    /// The grace of the shutdown under way, once it has one.
    grace: Cell<Option<Duration>>,
    /// Fires once the shutdown has started.
    started: Shutdown,
    /// Fires once the grace has passed.
    cancel: Shutdown,
    /// Counts the calls of shielded services running (never fires).
    shielded: Shutdown,
}

impl CallStop {
    /// The shutdown started, giving the calls in flight `grace` (`None`:
    /// as long as they need). Started twice (HTTP/2 and HTTP/3 share a
    /// slot), the shorter grace wins.
    pub(crate) fn start(&self, grace: Option<Duration>) {
        let shorter = match (self.grace.get(), grace) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.grace.set(shorter);
        self.started.fire();
    }

    /// The grace of the shutdown under way, if it has one.
    pub(crate) fn grace(&self) -> Option<Duration> {
        self.grace.get()
    }

    /// A watch fired once the shutdown has started: for a response stream
    /// that ends then.
    pub(crate) fn watch_start(&self) -> Watch {
        self.started.watch()
    }

    /// A call's watch: fired once the call must be cancelled.
    pub(crate) fn watch(&self) -> Watch {
        self.cancel.watch()
    }

    /// Cancels every call still running, and any that starts later.
    pub(crate) fn cancel(&self) {
        self.cancel.fire();
    }

    /// The mark of a call of a shielded service, kept until its handler
    /// ends: its handler may run on after its client and its connection are
    /// gone, so the slot serves until no such mark is left
    /// ([`poll_shielded`](Self::poll_shielded)).
    pub(crate) fn shield(&self) -> Watch {
        self.shielded.watch()
    }

    /// Ready once no handler of a shielded service is running; until then
    /// `cx` is woken as the last one ends.
    pub(crate) fn poll_shielded(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.shielded.poll_drained(cx)
    }
}

/// **Hidden and unstable.** In a streaming response's extensions, it ends
/// the call with its status as soon as the graceful shutdown of the call's
/// server starts, rather than when the stream ends: for a stream that
/// doesn't end on its own, such as `grpc.health.v1.Health/Watch`, which
/// would otherwise hold the shutdown up until its grace, or for good
/// without one. The response's trailers go out with the status. A unary
/// response ignores it.
#[derive(Debug, Clone)]
pub struct EndOnShutdown(pub Status);

#[cfg(test)]
mod tests;
