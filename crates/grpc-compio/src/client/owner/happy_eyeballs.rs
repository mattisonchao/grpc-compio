//! Happy Eyeballs (RFC 8305), as gRFC A61 has gRPC connect: the order to
//! try a list of addresses in, and when to start each attempt.
//!
//! [`interleave_by`] orders the list: families alternate, starting with the
//! family of the first address, and each family keeps its own order (RFC
//! 8305 section 4, after the resolver's RFC 6724 sort).
//!
//! A [`Race`] then starts the attempts. The first starts at once. While an
//! attempt runs and addresses are left, a timer runs for the connection
//! attempt delay (250 ms): when it fires, the next attempt starts and the
//! earlier ones keep running. When the latest attempt fails first, the next
//! starts at once. The first attempt to succeed wins; the race is lost once
//! every attempt has failed.
//!
//! The race never reads the clock or does I/O: its user starts the attempts
//! it asks for, reports how they end with the current time, and calls
//! [`Race::tick`] at [`Race::poll_timeout`].

use crate::util::later;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// How long an attempt runs alone before the next one starts (RFC 8305
/// section 5, gRFC A61).
pub(crate) const CONNECTION_ATTEMPT_DELAY: Duration = Duration::from_millis(250);

/// The address family of an address, for [`interleave_by`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Family {
    V4,
    V6,
}

impl Family {
    pub(crate) fn of(address: &SocketAddr) -> Family {
        if address.is_ipv4() {
            Family::V4
        } else {
            Family::V6
        }
    }
}

/// Reorders `items` so that their keys (address families) alternate: one of
/// the first item's key, then one of the next key seen, and so on in turn,
/// each key keeping its items' order. Items with the same key stay in
/// order; a list of one key is unchanged.
pub(crate) fn interleave_by<T, K: PartialEq>(items: Vec<T>, key: impl Fn(&T) -> K) -> Vec<T> {
    let total = items.len();
    // One queue per key, in the order keys first appear.
    let mut groups: Vec<(K, VecDeque<T>)> = Vec::new();
    for item in items {
        let k = key(&item);
        match groups.iter_mut().find(|(g, _)| *g == k) {
            Some((_, queue)) => queue.push_back(item),
            None => groups.push((k, VecDeque::from([item]))),
        }
    }
    let mut out = Vec::with_capacity(total);
    while out.len() < total {
        for (_, queue) in &mut groups {
            if let Some(item) = queue.pop_front() {
                out.push(item);
            }
        }
    }
    out
}

/// What to do next in a [`Race`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    /// Start an attempt on the address at this index.
    Attempt(usize),
    /// Wait for an attempt to end, or for the timer.
    Wait,
    /// Every attempt failed: the race is lost.
    AllFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attempt {
    NotStarted,
    Running,
    Failed,
}

/// One Happy Eyeballs pass over a list of addresses, by index.
#[derive(Debug)]
pub(crate) struct Race {
    attempts: Vec<Attempt>,
    /// The index of the next attempt to start.
    next: usize,
    /// When the next attempt starts if nothing ends before.
    timer: Option<Instant>,
    delay: Duration,
    failed: usize,
}

impl Race {
    /// A race over `count` addresses, starting attempts `delay` apart.
    pub(crate) fn new(count: usize, delay: Duration) -> Self {
        Race {
            attempts: vec![Attempt::NotStarted; count],
            next: 0,
            timer: None,
            delay,
            failed: 0,
        }
    }

    /// Starts the race: the first attempt, or `AllFailed` when there are no
    /// addresses.
    pub(crate) fn start(&mut self, now: Instant) -> Next {
        if self.attempts.is_empty() {
            return Next::AllFailed;
        }
        self.start_next(now)
    }

    fn start_next(&mut self, now: Instant) -> Next {
        let Some(slot) = self.attempts.get_mut(self.next) else {
            self.timer = None;
            return Next::Wait;
        };
        *slot = Attempt::Running;
        let index = self.next;
        self.next += 1;
        // The last address waits for its attempt to end.
        self.timer = (self.next < self.attempts.len()).then(|| later(now, self.delay));
        Next::Attempt(index)
    }

    /// The attempt at `index` failed. Reports for attempts that aren't
    /// running are ignored.
    pub(crate) fn failed(&mut self, index: usize, now: Instant) -> Next {
        let Some(attempt) = self.attempts.get_mut(index) else {
            return Next::Wait;
        };
        if *attempt != Attempt::Running {
            return Next::Wait;
        }
        *attempt = Attempt::Failed;
        self.failed += 1;
        if self.failed == self.attempts.len() {
            self.timer = None;
            return Next::AllFailed;
        }
        // The latest attempt failed before the timer: the next starts now.
        if index + 1 == self.next && self.next < self.attempts.len() {
            return self.start_next(now);
        }
        Next::Wait
    }

    /// Time passed: when the timer is due, the next attempt starts.
    pub(crate) fn tick(&mut self, now: Instant) -> Next {
        match self.timer {
            Some(at) if at <= now => self.start_next(now),
            _ => Next::Wait,
        }
    }

    /// When [`tick`](Self::tick) must be called next, if ever.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        self.timer
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const D: Duration = CONNECTION_ATTEMPT_DELAY;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn the_next_attempt_starts_after_the_delay_without_stopping_the_first() {
        let t0 = Instant::now();
        let mut race = Race::new(3, D);
        assert_eq!(race.start(t0), Next::Attempt(0));
        assert_eq!(race.poll_timeout(), Some(t0 + D));
        assert_eq!(race.tick(t0 + ms(249)), Next::Wait);
        assert_eq!(race.tick(t0 + D), Next::Attempt(1));
        assert_eq!(race.poll_timeout(), Some(t0 + 2 * D));
        assert_eq!(race.tick(t0 + 2 * D), Next::Attempt(2));
        // The last address has no timer: it waits for the attempts to end.
        assert_eq!(race.poll_timeout(), None);
        assert_eq!(race.tick(t0 + ms(10_000)), Next::Wait);
        assert_eq!(race.failed(1, t0 + ms(600)), Next::Wait);
        assert_eq!(race.failed(0, t0 + ms(700)), Next::Wait);
        assert_eq!(race.failed(2, t0 + ms(800)), Next::AllFailed);
    }

    #[test]
    fn a_failure_before_the_delay_starts_the_next_at_once() {
        let t0 = Instant::now();
        let mut race = Race::new(3, D);
        assert_eq!(race.start(t0), Next::Attempt(0));
        assert_eq!(race.failed(0, t0 + ms(10)), Next::Attempt(1));
        // A fresh delay from the new attempt.
        assert_eq!(race.poll_timeout(), Some(t0 + ms(10) + D));
        assert_eq!(race.tick(t0 + ms(10) + D), Next::Attempt(2));
        assert_eq!(race.poll_timeout(), None);
    }

    #[test]
    fn an_earlier_failure_waits_for_the_timer() {
        let t0 = Instant::now();
        let mut race = Race::new(3, D);
        race.start(t0);
        assert_eq!(race.tick(t0 + D), Next::Attempt(1));
        // Attempt 1 is the latest and still runs: 0 failing changes nothing.
        assert_eq!(race.failed(0, t0 + ms(300)), Next::Wait);
        assert_eq!(race.poll_timeout(), Some(t0 + 2 * D));
        assert_eq!(race.failed(1, t0 + ms(400)), Next::Attempt(2));
    }

    #[test]
    fn stray_and_repeated_reports_are_ignored() {
        let t0 = Instant::now();
        let mut race = Race::new(2, D);
        race.start(t0);
        assert_eq!(race.failed(1, t0), Next::Wait);
        assert_eq!(race.failed(7, t0), Next::Wait);
        assert_eq!(race.failed(0, t0), Next::Attempt(1));
        assert_eq!(race.failed(0, t0), Next::Wait);
        assert_eq!(race.failed(1, t0), Next::AllFailed);
    }

    #[test]
    fn one_or_no_address() {
        let t0 = Instant::now();
        let mut race = Race::new(1, D);
        assert_eq!(race.start(t0), Next::Attempt(0));
        assert_eq!(race.poll_timeout(), None);
        assert_eq!(race.failed(0, t0), Next::AllFailed);
        assert_eq!(Race::new(0, D).start(t0), Next::AllFailed);
    }

    #[test]
    fn interleaving_alternates_families_from_the_first() {
        let a = |s: &str| -> SocketAddr { s.parse().unwrap() };
        let list = vec![
            a("[::1]:1"),
            a("[::2]:1"),
            a("[::3]:1"),
            a("10.0.0.1:1"),
            a("10.0.0.2:1"),
        ];
        assert_eq!(
            interleave_by(list, Family::of),
            vec![
                a("[::1]:1"),
                a("10.0.0.1:1"),
                a("[::2]:1"),
                a("10.0.0.2:1"),
                a("[::3]:1"),
            ]
        );
        let v4 = vec![a("10.0.0.2:1"), a("10.0.0.1:1")];
        assert_eq!(interleave_by(v4.clone(), Family::of), v4);
        let mixed = vec![a("10.0.0.1:1"), a("10.0.0.2:1"), a("[::1]:1")];
        assert_eq!(
            interleave_by(mixed, Family::of),
            vec![a("10.0.0.1:1"), a("[::1]:1"), a("10.0.0.2:1")]
        );
        assert!(interleave_by(Vec::<u8>::new(), |_| 0).is_empty());
    }

    #[test]
    fn interleaving_keeps_items_without_a_family_in_a_turn_of_their_own() {
        let items = vec![
            (1, None),
            (2, Some(Family::V6)),
            (3, None),
            (4, Some(Family::V4)),
        ];
        let order: Vec<i32> = interleave_by(items, |(_, f)| *f)
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(order, [1, 2, 4, 3]);
    }
}
