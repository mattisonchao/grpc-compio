//! The calls of one connection past its concurrency limit, without any I/O.
//!
//! With `Server::concurrency_limit_per_connection(n)`, a connection runs at
//! most `n` calls at once. A call that arrives while `n` run waits in a
//! queue of bounded length, first in, first out, and starts when one of the
//! running calls ends. Its deadline runs while it waits: one that passes
//! takes it out of the queue, to be answered `DeadlineExceeded`. A call that
//! finds the queue full is not queued: the driver sheds it.
//!
//! [`CallQueue`] holds the waiting calls (`T`, whatever the driver needs to
//! start or answer one) and counts the running ones. The driver reports a
//! call that started running ([`CallQueue::opened`]) and one that ended
//! ([`CallQueue::ended`]), then takes the calls [`CallQueue::next`] lets
//! start. A waiting call the client gave up on leaves at once, through
//! [`CallQueue::remove_where`], and gives its place back.

use std::collections::VecDeque;
use std::time::Instant;

/// The concurrency limit of one connection, and its queue's length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ConcurrencyLimit {
    /// The most calls running at once.
    pub(crate) running: usize,
    /// The most calls waiting at once.
    pub(crate) queued: usize,
}

/// What became of a call offered to the queue.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Offer<T> {
    /// It may run now.
    Start(T),
    /// It waits in the queue.
    Queued,
    /// The queue is full, or there is no room for it elsewhere: shed it.
    Full(T),
}

/// One connection's running-call count and waiting calls.
#[derive(Debug)]
pub(crate) struct CallQueue<T> {
    limit: ConcurrencyLimit,
    running: usize,
    waiting: VecDeque<(T, Option<Instant>)>,
    /// The earliest deadline of a waiting call.
    earliest: Option<Instant>,
}

impl<T> CallQueue<T> {
    pub(crate) fn new(limit: ConcurrencyLimit) -> Self {
        CallQueue {
            limit,
            running: 0,
            waiting: VecDeque::new(),
            earliest: None,
        }
    }

    /// The calls running now.
    #[cfg(test)]
    pub(crate) fn running(&self) -> usize {
        self.running
    }

    /// The calls waiting now.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.waiting.len()
    }

    /// A new call, which must end by `deadline`. `room` says whether it may
    /// wait, as far as anything outside this connection is concerned (the
    /// core's own queue bound).
    pub(crate) fn offer(&mut self, call: T, deadline: Option<Instant>, room: bool) -> Offer<T> {
        // Calls start in the order they came: none jumps the queue.
        if self.running < self.limit.running && self.waiting.is_empty() {
            return Offer::Start(call);
        }
        if !room || self.waiting.len() >= self.limit.queued {
            return Offer::Full(call);
        }
        self.waiting.push_back((call, deadline));
        if let Some(deadline) = deadline {
            self.earliest = Some(self.earliest.map_or(deadline, |e| e.min(deadline)));
        }
        Offer::Queued
    }

    /// A call started running (not every call offered or taken does: one
    /// refused before its handler never runs).
    pub(crate) fn opened(&mut self) {
        self.running += 1;
    }

    /// A running call ended.
    pub(crate) fn ended(&mut self) {
        debug_assert!(self.running > 0, "a call ended that never ran");
        self.running = self.running.saturating_sub(1);
    }

    /// The next waiting call, when there is room for it to run.
    pub(crate) fn next(&mut self) -> Option<T> {
        if self.running >= self.limit.running {
            return None;
        }
        let (call, deadline) = self.waiting.pop_front()?;
        if deadline.is_some() && deadline == self.earliest {
            self.earliest = self.find_earliest();
        }
        Some(call)
    }

    /// Takes out every waiting call whose deadline has passed by `now`,
    /// pushing it onto `out`.
    pub(crate) fn expire(&mut self, now: Instant, out: &mut Vec<T>) {
        if self.earliest.is_none_or(|earliest| now < earliest) {
            return;
        }
        let mut kept = VecDeque::with_capacity(self.waiting.len());
        for (call, deadline) in self.waiting.drain(..) {
            if deadline.is_some_and(|deadline| now >= deadline) {
                out.push(call);
            } else {
                kept.push_back((call, deadline));
            }
        }
        self.waiting = kept;
        self.earliest = self.find_earliest();
    }

    /// Takes out every waiting call `gone` picks, pushing it onto `out`. The
    /// others keep their order. `gone` sees each waiting call once, in
    /// order. It runs on every wake of the driver while calls wait, so it
    /// allocates nothing; removals are rare.
    pub(crate) fn remove_where(&mut self, mut gone: impl FnMut(&mut T) -> bool, out: &mut Vec<T>) {
        let mut removed = false;
        let mut i = 0;
        while let Some((call, _)) = self.waiting.get_mut(i) {
            if gone(call) {
                let (call, _) = self.waiting.remove(i).expect("index `i` was just read");
                out.push(call);
                removed = true;
            } else {
                i += 1;
            }
        }
        if removed {
            self.earliest = self.find_earliest();
        }
    }

    /// Whether no call waits.
    pub(crate) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    /// When the next waiting call's deadline passes, if one has a deadline.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        self.earliest
    }

    fn find_earliest(&self) -> Option<Instant> {
        self.waiting
            .iter()
            .filter_map(|(_, deadline)| *deadline)
            .min()
    }
}

#[cfg(test)]
mod tests;
