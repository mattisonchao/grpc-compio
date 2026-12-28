//! Failing over: a call marked idempotent whose stream broke before the
//! response headers is opened again on another server, once.

use super::*;
use crate::request::Idempotent;

impl Redirecting {
    /// Whether the call, whose stream broke with `UNAVAILABLE` (its server
    /// was lost) before the response headers, the call's first such loss,
    /// is opened again on another server: when it is marked
    /// [idempotent](crate::Request::set_idempotent), as it may have run on
    /// the lost server, and can still be redirected (its whole request
    /// kept, redirects left).
    pub(super) fn may_fail_over(&self) -> bool {
        matches!(self.call.extensions.get(), Some(Idempotent(true))) && self.can_follow()
    }

    /// Opens the call again on another server than the lost one, through
    /// the channel, leaving the broken stream; as a redirect, it counts
    /// against the call's redirects.
    pub(super) fn fail_over(&mut self) {
        let Some(follow) = self.call.follow.upgrade() else {
            return; // coverage: unreachable (`may_fail_over` checked it just before)
        };
        let Inner::Open(old) = &mut self.inner else {
            return; // coverage: unreachable (the open stream is what broke)
        };
        // It has failed; this frees it.
        old.reset(Reset::NoError);
        self.hops += 1;
        tracing::debug!(lost = self.server, hops = self.hops, "failing over");
        let opening = follow.fail_over(&self.call, self.server, self.head.request());
        self.inner = Inner::Opening(opening);
    }
}
