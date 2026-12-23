//! The client's load report counters (`ClientStats`): pickers count the
//! calls they start and drop, the calls' trackers count how they ended, and
//! the balancer stream takes a report every interval.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use grpc_compio::client::__internal::{CallCounter, CallTracker};

use crate::pb::{ClientStats, ClientStatsPerToken};

/// The counters since the last report.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    started: Cell<i64>,
    /// How the calls sent to backends ended.
    calls: Rc<CallCounter>,
    /// Dropped calls, by the server list entry's token.
    drops: RefCell<BTreeMap<Rc<str>, i64>>,
}

impl Stats {
    /// A call goes to a backend: it counts as started now, and as finished
    /// (by how) when `tracker` finishes.
    pub(crate) fn start(&self, tracker: &mut CallTracker) {
        self.started.set(self.started.get() + 1);
        tracker.track(self.calls.clone());
    }

    /// A call was dropped by an entry with `token`: it started and finished.
    pub(crate) fn drop_call(&self, token: &Rc<str>) {
        self.started.set(self.started.get() + 1);
        *self.drops.borrow_mut().entry(token.clone()).or_default() += 1;
    }

    /// The counts since the last call, and resets them. Calls still in
    /// flight count as finished in a later report.
    pub(crate) fn take(&self) -> ClientStats {
        let (succeeded, failed) = self.calls.take_results();
        let (not_sent, received) = self.calls.take_send_results();
        let drops: Vec<ClientStatsPerToken> = std::mem::take(&mut *self.drops.borrow_mut())
            .into_iter()
            .map(|(token, num_calls)| ClientStatsPerToken {
                load_balance_token: token.to_string(),
                num_calls,
            })
            .collect();
        let dropped: i64 = drops.iter().map(|d| d.num_calls).sum();
        ClientStats {
            timestamp: None,
            num_calls_started: self.started.take(),
            num_calls_finished: count(succeeded + failed + not_sent) + dropped,
            num_calls_finished_with_client_failed_to_send: count(not_sent),
            num_calls_finished_known_received: count(received),
            calls_finished_with_drop: drops,
        }
    }
}

fn count(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// Whether a report counts nothing.
pub(crate) fn is_zero(stats: &ClientStats) -> bool {
    stats.num_calls_started == 0
        && stats.num_calls_finished == 0
        && stats.num_calls_finished_with_client_failed_to_send == 0
        && stats.num_calls_finished_known_received == 0
        && stats.calls_finished_with_drop.is_empty()
}

#[cfg(test)]
mod tests;
