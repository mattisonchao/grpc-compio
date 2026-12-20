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
}

impl CallCounter {
    /// Calls started and not yet finished.
    pub fn outstanding(&self) -> u64 {
        self.outstanding.get()
    }

    /// The finished calls since the last call, as (succeeded, failed), and
    /// resets them.
    pub fn take_results(&self) -> (u64, u64) {
        (self.succeeded.take(), self.failed.take())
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

    /// The call ended; `succeeded` is whether its status was OK.
    pub fn finish(mut self, succeeded: bool) {
        for counter in self.first.take().into_iter().chain(self.more.drain(..)) {
            counter
                .outstanding
                .set(counter.outstanding.get().saturating_sub(1));
            let outcome = if succeeded {
                &counter.succeeded
            } else {
                &counter.failed
            };
            outcome.set(outcome.get() + 1);
        }
    }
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
