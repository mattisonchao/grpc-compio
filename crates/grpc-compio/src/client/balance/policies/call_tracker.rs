use std::cell::Cell;
use std::rc::Rc;

/// Counts the calls of one endpoint for a policy: open calls, and finished
/// ones by outcome. Calls write it through their [`CallTracker`]; its policy
/// reads and resets it.
#[derive(Debug, Default)]
pub struct CallCounter {
    outstanding: Cell<u64>,
    succeeded: Cell<u64>,
    failed: Cell<u64>,
    not_sent: Cell<u64>,
    received: Cell<u64>,
}

impl CallCounter {
    /// Calls started and not yet finished.
    pub fn outstanding(&self) -> u64 {
        self.outstanding.get()
    }

    /// The finished calls since the last call, as (succeeded, failed), and
    /// resets them. Only calls whose request was sent count (see
    /// [`CallEnd::request_sent`]).
    pub fn take_results(&self) -> (u64, u64) {
        (self.succeeded.take(), self.failed.take())
    }

    /// The finished calls since the last call, as (not sent, sent with
    /// response headers received), and resets them. Calls finished with
    /// [`CallTracker::finish`] count in neither. grpclb's client load reports
    /// take these (`num_calls_finished_with_client_failed_to_send` and
    /// `num_calls_finished_known_received`).
    pub fn take_send_results(&self) -> (u64, u64) {
        (self.not_sent.take(), self.received.take())
    }
}

/// How a call ended, for [`CallTracker::finish_with`]: its status, and how
/// far it got. gRPC C++ gives LB policies the same facts.
///
/// ```
/// use grpc_compio::client::lb::CallEnd;
///
/// let end = CallEnd::sent(false, true);
/// assert!(end.request_sent && end.response_headers_received && !end.succeeded);
/// assert!(!CallEnd::not_sent().request_sent);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct CallEnd {
    /// Whether the call's status was OK.
    pub succeeded: bool,
    /// Whether the request's headers went out on a connection. A call that
    /// failed after its pick and before its stream opened was not sent.
    pub request_sent: bool,
    /// Whether the server's response headers (or a Trailers-Only response)
    /// arrived.
    pub response_headers_received: bool,
}

impl CallEnd {
    /// A call that ended after its pick without its request being sent.
    pub fn not_sent() -> Self {
        CallEnd {
            succeeded: false,
            request_sent: false,
            response_headers_received: false,
        }
    }

    /// A call whose request was sent; `succeeded` is whether its status was
    /// OK, and `response_headers_received` whether the server's response
    /// headers arrived.
    pub fn sent(succeeded: bool, response_headers_received: bool) -> Self {
        CallEnd {
            succeeded,
            request_sent: true,
            response_headers_received,
        }
    }
}

/// Reports a call's end to the [`CallCounter`]s that track it. Dropping it
/// without [`finish`](Self::finish) ends the call with no outcome counted.
#[derive(Debug, Default)]
pub struct CallTracker {
    pub(super) first: Option<Rc<CallCounter>>,
    more: Vec<Rc<CallCounter>>,
}

impl CallTracker {
    /// Counts the call as open on `counter` until it ends.
    pub fn track(&mut self, counter: Rc<CallCounter>) {
        counter.outstanding.set(counter.outstanding.get() + 1);
        if self.first.is_none() {
            self.first = Some(counter);
        } else {
            self.more.push(counter);
        }
    }

    /// The call ended after its request was sent; `succeeded` is whether its
    /// status was OK. It counts in [`CallCounter::take_results`] only.
    pub fn finish(self, succeeded: bool) {
        self.end(|counter| {
            bump(if succeeded {
                &counter.succeeded
            } else {
                &counter.failed
            })
        });
    }

    /// The call ended as `end` says. Policies that report on calls (grpclb's
    /// client load reports) need to know whether it was sent and whether the
    /// server answered: see [`CallCounter::take_send_results`]. A call that
    /// was not sent counts in neither success nor failure.
    pub fn finish_with(self, end: CallEnd) {
        self.end(|counter| {
            if !end.request_sent {
                bump(&counter.not_sent);
                return;
            }
            bump(if end.succeeded {
                &counter.succeeded
            } else {
                &counter.failed
            });
            if end.response_headers_received {
                bump(&counter.received);
            }
        });
    }

    fn end(mut self, count: impl Fn(&CallCounter)) {
        for counter in self.first.take().into_iter().chain(self.more.drain(..)) {
            counter
                .outstanding
                .set(counter.outstanding.get().saturating_sub(1));
            count(&counter);
        }
    }
}

fn bump(cell: &Cell<u64>) {
    cell.set(cell.get() + 1);
}

impl Drop for CallTracker {
    fn drop(&mut self) {
        for counter in self.first.take().into_iter().chain(self.more.drain(..)) {
            counter
                .outstanding
                .set(counter.outstanding.get().saturating_sub(1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tracked(counter: &Rc<CallCounter>) -> CallTracker {
        let mut tracker = CallTracker::default();
        tracker.track(counter.clone());
        tracker
    }

    #[test]
    fn finish_with_counts_how_far_calls_got() {
        let counter = Rc::new(CallCounter::default());
        tracked(&counter).finish_with(CallEnd::not_sent());
        tracked(&counter).finish_with(CallEnd::sent(true, true));
        tracked(&counter).finish_with(CallEnd::sent(false, false));
        tracked(&counter).finish_with(CallEnd::sent(false, true));
        tracked(&counter).finish(true);
        assert_eq!(counter.outstanding(), 0);
        assert_eq!(counter.take_results(), (2, 2));
        assert_eq!(counter.take_send_results(), (1, 2));
        assert_eq!(counter.take_send_results(), (0, 0));
    }
}
