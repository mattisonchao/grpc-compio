//! Checks of recorded timing against gRFC A6 and the deadline rules.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::record::{Arrival, Attempt, AttemptKind};

/// A retry policy's backoff (gRFC A6): `initialBackoff`,
/// `backoffMultiplier` and `maxBackoff`, and the jitter around it.
///
/// grpc-compio waits `min(initial * multiplier^n, max)` before retry `n`,
/// give or take 20%, as gRPC C++ and grpc-go do (A6 itself draws from
/// zero up to that).
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct Backoff {
    pub initial: Duration,
    pub multiplier: f64,
    pub max: Duration,
    /// How far a wait may stray from the backoff, as a fraction of it: 0.2
    /// by default.
    pub jitter: f64,
}

/// Allowed for rounding: waits are whole nanoseconds.
const ROUNDING: Duration = Duration::from_micros(1);

impl Backoff {
    /// The policy's backoff, with grpc-compio's 20% jitter.
    pub fn new(initial: Duration, multiplier: f64, max: Duration) -> Self {
        Self {
            initial,
            multiplier,
            max,
            jitter: 0.2,
        }
    }

    /// Sets the jitter, as a fraction of the backoff.
    pub fn jitter(mut self, jitter: f64) -> Self {
        self.jitter = jitter;
        self
    }

    /// The backoff before retry `n` (0 for the first retry), before jitter:
    /// `min(initial * multiplier^n, max)`.
    pub fn bound(&self, n: u32) -> Duration {
        let grown = self.initial.as_secs_f64() * self.multiplier.powi(n as i32);
        Duration::try_from_secs_f64(grown).map_or(self.max, |grown| grown.min(self.max))
    }

    /// The shortest and longest wait before retry `n`, with the jitter.
    pub fn range(&self, n: u32) -> (Duration, Duration) {
        let bound = self.bound(n);
        let low = bound.mul_f64((1.0 - self.jitter).max(0.0));
        let high = Duration::try_from_secs_f64(bound.as_secs_f64() * (1.0 + self.jitter))
            .unwrap_or(Duration::MAX);
        (low.saturating_sub(ROUNDING), high.saturating_add(ROUNDING))
    }
}

/// Recorded timing that breaks a rule.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum TimingError {
    /// A retry waited outside what its backoff allows.
    #[error(
        "call {call}: retry {retry} (attempt {number}) waited {waited:?}, outside its backoff's {low:?} to {high:?}"
    )]
    Backoff {
        call: u64,
        /// The attempt.
        number: u32,
        /// Which retry it is, from 0.
        retry: u32,
        waited: Duration,
        low: Duration,
        high: Duration,
    },
    /// The attempt before a retry never ended, so the retry has no backoff
    /// to check.
    #[error("call {call}: attempt {number} came before a retry but never ended")]
    NotEnded { call: u64, number: u32 },
    /// A hedged attempt started neither one hedging delay after the
    /// attempt before it nor when an earlier attempt failed.
    #[error("call {call}: hedged attempt {number} started {after:?} after attempt {}, not {delay:?}", number - 1)]
    Hedging {
        call: u64,
        number: u32,
        after: Duration,
        delay: Duration,
    },
    /// A call made while serving a call with a deadline had none.
    #[error("call {call} (attempt {number}) has no deadline, though the call it serves has one")]
    NoDeadline { call: u64, number: u32 },
    /// A call made while serving a call ends after it.
    #[error("call {call} (attempt {number}) ends {late:?} after the call it serves")]
    Deadline {
        call: u64,
        number: u32,
        late: Duration,
    },
}

/// `attempts` by call, each in order.
fn by_call(attempts: &[Attempt]) -> BTreeMap<u64, Vec<&Attempt>> {
    let mut calls: BTreeMap<u64, Vec<&Attempt>> = BTreeMap::new();
    for attempt in attempts {
        calls.entry(attempt.call).or_default().push(attempt);
    }
    for attempts in calls.values_mut() {
        attempts.sort_by_key(|attempt| attempt.number);
    }
    calls
}

/// Checks that each retry in `attempts` waited, after the attempt before it
/// ended, what `backoff` allows: retry `n` of a call (from 0) within
/// [`Backoff::range`]`(n)`. Transparent retries don't
/// count, and wait for nothing. Assumes the servers sent no
/// `grpc-retry-pushback-ms`, which resets the backoff.
pub fn assert_backoff(attempts: &[Attempt], backoff: Backoff) -> Result<(), TimingError> {
    for (call, attempts) in by_call(attempts) {
        let mut retry = 0;
        for pair in attempts.windows(2) {
            let (before, attempt) = (pair[0], pair[1]);
            if attempt.kind != AttemptKind::Retry {
                continue;
            }
            let ended = before.ended.ok_or(TimingError::NotEnded {
                call,
                number: before.number,
            })?;
            let waited = attempt.at.saturating_duration_since(ended);
            let (low, high) = backoff.range(retry);
            if waited < low || waited > high {
                return Err(TimingError::Backoff {
                    call,
                    number: attempt.number,
                    retry,
                    waited,
                    low,
                    high,
                });
            }
            retry += 1;
        }
    }
    Ok(())
}

/// Checks that each hedged attempt in `attempts` started as gRFC A6 says:
/// `delay` (the policy's `hedgingDelay`) after the attempt before it
/// started, or at once when an earlier attempt failed. Assumes no
/// `grpc-retry-pushback-ms`.
pub fn assert_hedging(attempts: &[Attempt], delay: Duration) -> Result<(), TimingError> {
    for (call, attempts) in by_call(attempts) {
        for (i, attempt) in attempts.iter().enumerate().skip(1) {
            if attempt.kind != AttemptKind::Hedge {
                continue;
            }
            let before = attempts[i - 1];
            let after = attempt.at.saturating_duration_since(before.at);
            let on_time = after == delay;
            let on_failure = attempts[..i].iter().any(|a| a.ended == Some(attempt.at));
            if !on_time && !on_failure {
                return Err(TimingError::Hedging {
                    call,
                    number: attempt.number,
                    after,
                    delay,
                });
            }
        }
    }
    Ok(())
}

/// Checks that the deadline of `outer`, a call that arrived at a server,
/// carried to the calls the server made while serving it: every attempt in
/// `inner` that started on that server's machine during the call ends no
/// later than `outer`. For a chain of hops, check each hop against the
/// next.
///
/// It compares deadlines, not `grpc-timeout`s: a timeout is relative, and
/// doesn't shrink while the request is in flight, so each hop's timeout as
/// it arrives outlasts its caller's by the time on the wire.
pub fn assert_deadline_propagated(outer: &Arrival, inner: &[Attempt]) -> Result<(), TimingError> {
    let Some(timeout) = outer.timeout else {
        return Ok(());
    };
    let deadline = outer.at + timeout;
    let during = inner
        .iter()
        .filter(|a| a.machine == outer.machine && a.at >= outer.at && a.at <= deadline);
    for attempt in during {
        let (call, number) = (attempt.call, attempt.number);
        let ends = attempt
            .deadline
            .ok_or(TimingError::NoDeadline { call, number })?;
        if ends > deadline {
            let late = ends - deadline;
            return Err(TimingError::Deadline { call, number, late });
        }
    }
    Ok(())
}

/// The time between each instant and the next, such as between keep-alive
/// PINGs.
pub fn intervals(instants: impl IntoIterator<Item = Instant>) -> Vec<Duration> {
    let instants: Vec<Instant> = instants.into_iter().collect();
    instants
        .windows(2)
        .map(|pair| pair[1].saturating_duration_since(pair[0]))
        .collect()
}
