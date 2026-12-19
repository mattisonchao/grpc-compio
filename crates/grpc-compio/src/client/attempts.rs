//! The attempts of one call under a retry or hedging policy (gRFC A6), as a
//! sans-IO owner.
//!
//! [`Attempts`] decides when the call's attempts start, which one the call
//! commits to, and when the call fails. It does no I/O and reads no clock:
//! the call feeds it events (an attempt received response headers, an
//! attempt ended, a timer fired, the replay buffer overflowed) with the
//! current time, and carries out the [`Action`]s it returns. Its next
//! deadline (a retry's backoff, the next hedged attempt) is
//! [`poll_timeout`](Attempts::poll_timeout).
//!
//! The decisions themselves come from the service config's pieces:
//! [`RetryState`] for retries, [`HedgingPolicy::on_failure`] for hedging,
//! and the channel's [`RetryThrottler`].
//!
//! A call commits to an attempt when that attempt receives response headers
//! (or ends with `OK` without them), when the replay buffer overflows, or
//! when no further attempt may be made. After the commit the call simply
//! follows that attempt; the owner only records its success for
//! throttling.

use std::time::Instant;

use super::service_config::{
    HedgingDecision, HedgingPolicy, Pushback, RetryDecision, RetryPolicy, RetryState,
    RetryThrottler,
};
use crate::{Code, Status};

/// How a call's attempts are made.
#[derive(Clone, Debug)]
pub(crate) enum Policy {
    /// One attempt, plus transparent retries.
    Single,
    /// Attempts one after another, as the retry policy allows.
    Retry(RetryPolicy),
    /// Attempts every `hedgingDelay`, in parallel, until one commits.
    Hedging(HedgingPolicy),
}

/// How far a failed attempt got, for transparent retries (gRFC A6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reached {
    /// The attempt never left the client (no stream was opened): it may be
    /// retried transparently any number of times.
    NotSent,
    /// The server refused the stream before its application saw it
    /// (`REFUSED_STREAM`, or a GOAWAY that excludes it): it may be retried
    /// transparently once per call.
    Unprocessed,
    /// The server's application may have seen it.
    Server,
}

/// How an attempt ended.
#[derive(Clone, Debug)]
pub(crate) enum Ended {
    /// With `OK`.
    Ok,
    /// With this status (not `OK`), having got as far as `reached`.
    Failed { status: Status, reached: Reached },
}

/// What the call should do.
#[derive(Clone, Debug)]
pub(crate) enum Action {
    /// Start attempt `attempt`, replaying the buffered request. It carries
    /// `grpc-previous-rpc-attempts: previous` when `previous` is above zero.
    Start { attempt: u32, previous: u32 },
    /// Cancel attempt `attempt`, which is still in flight.
    Cancel { attempt: u32 },
    /// The call is committed to `attempt`: its response is the call's, and
    /// the replay buffer can be freed.
    Commit { attempt: u32 },
    /// The call fails with this status. No attempt is in flight.
    Fail(Status),
}

// `Status` has no `PartialEq`: a failure compares by code and message.
impl PartialEq for Action {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Start {
                    attempt: a,
                    previous: p,
                },
                Self::Start {
                    attempt: b,
                    previous: q,
                },
            ) => a == b && p == q,
            (Self::Cancel { attempt: a }, Self::Cancel { attempt: b })
            | (Self::Commit { attempt: a }, Self::Commit { attempt: b }) => a == b,
            (Self::Fail(a), Self::Fail(b)) => a.code() == b.code() && a.message() == b.message(),
            _ => false,
        }
    }
}

/// What an event needs besides the time: the channel's throttler, if the
/// service config sets one, and a uniform random number in `[0, 1)` for
/// backoff jitter.
pub(crate) struct Ctx<'a> {
    pub(crate) throttler: Option<&'a mut RetryThrottler>,
    pub(crate) jitter: f64,
}

impl Ctx<'_> {
    fn throttler(&mut self) -> Option<&mut RetryThrottler> {
        self.throttler.as_deref_mut()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    InFlight,
    Done,
}

/// One call's attempts.
#[derive(Debug)]
pub(crate) struct Attempts {
    policy: Policy,
    retry: RetryState,
    /// Every attempt started, by index.
    attempts: Vec<Phase>,
    /// Attempts started that count against `maxAttempts` (not transparent
    /// retries).
    counted: u32,
    committed: Option<u32>,
    /// Whether the call has failed.
    failed: bool,
    /// When the next attempt starts: a retry after its backoff, or the next
    /// hedged attempt.
    timer: Option<Instant>,
    /// Hedging only: no more attempts will be sent.
    hedging_stopped: bool,
    /// A transparent retry of an unprocessed attempt was made.
    used_unprocessed_retry: bool,
    /// The status of the last attempt that failed, which the call fails
    /// with when it runs out of attempts.
    last_failure: Option<Status>,
}

impl Attempts {
    pub(crate) fn new(policy: Policy) -> Self {
        Attempts {
            policy,
            retry: RetryState::new(),
            attempts: Vec::new(),
            counted: 0,
            committed: None,
            failed: false,
            timer: None,
            hedging_stopped: false,
            used_unprocessed_retry: false,
            last_failure: None,
        }
    }

    /// Starts the call: its first attempt, and, when hedging, the timer of
    /// the second.
    pub(crate) fn start(&mut self, now: Instant) -> Vec<Action> {
        debug_assert!(self.attempts.is_empty(), "started twice");
        let actions = vec![self.start_attempt(true)];
        if let Policy::Hedging(policy) = &self.policy
            && self.counted < policy.max_attempts()
        {
            self.timer = Some(now + policy.hedging_delay());
        }
        actions
    }

    /// The next time [`on_timer`](Self::on_timer) has something to do.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        self.timer
    }

    /// The attempt the call committed to, if it has.
    pub(crate) fn committed(&self) -> Option<u32> {
        self.committed
    }

    /// Attempts started so far, transparent retries included.
    pub(crate) fn started(&self) -> u32 {
        self.attempts.len() as u32
    }

    /// Whether the call is over for this owner: committed, or failed.
    pub(crate) fn is_settled(&self) -> bool {
        self.committed.is_some() || self.failed
    }

    /// Attempt `attempt` received response headers: the call commits to it.
    pub(crate) fn on_headers(&mut self, attempt: u32) -> Vec<Action> {
        if self.is_settled() || !self.in_flight(attempt) {
            return Vec::new();
        }
        self.commit(attempt)
    }

    /// Attempt `attempt` ended.
    pub(crate) fn on_ended(
        &mut self,
        attempt: u32,
        ended: Ended,
        now: Instant,
        mut ctx: Ctx<'_>,
    ) -> Vec<Action> {
        if !self.in_flight(attempt) {
            return Vec::new();
        }
        self.attempts[attempt as usize] = Phase::Done;
        if let Some(committed) = self.committed {
            if committed == attempt
                && matches!(ended, Ended::Ok)
                && let Some(t) = ctx.throttler()
            {
                t.record_success();
            }
            return Vec::new();
        }
        if self.failed {
            return Vec::new();
        }
        let (status, reached) = match ended {
            Ended::Ok => {
                if let Some(t) = ctx.throttler() {
                    t.record_success();
                }
                return self.commit(attempt);
            }
            Ended::Failed { status, reached } => (status, reached),
        };

        if self.transparent_retry(reached) {
            self.last_failure = Some(status);
            return vec![self.start_attempt(false)];
        }

        let code = status.code();
        let pushback = Pushback::from_metadata(status.metadata());
        self.last_failure = Some(status);
        match self.policy.clone() {
            Policy::Single => self.fail(),
            Policy::Retry(policy) => {
                let jitter = ctx.jitter;
                let decision =
                    self.retry
                        .on_failure(&policy, code, pushback, ctx.throttler(), jitter);
                match decision {
                    RetryDecision::RetryAfter(delay) => {
                        self.timer = Some(now + delay);
                        Vec::new()
                    }
                    RetryDecision::NotRetryable
                    | RetryDecision::PushbackStop
                    | RetryDecision::Throttled
                    | RetryDecision::AttemptsExhausted => self.fail(),
                }
            }
            Policy::Hedging(policy) => match policy.on_failure(code, pushback, ctx.throttler()) {
                HedgingDecision::Fail => {
                    let mut actions = self.cancel_all_but(None);
                    actions.extend(self.fail());
                    actions
                }
                HedgingDecision::StopHedging => {
                    self.stop_hedging();
                    self.fail_if_idle()
                }
                HedgingDecision::SendNextAfter(delay) => {
                    if self.counted < policy.max_attempts() && !self.hedging_stopped {
                        self.timer = Some(now + delay);
                        if delay.is_zero() {
                            return self.on_timer(now, ctx);
                        }
                        Vec::new()
                    } else {
                        self.fail_if_idle()
                    }
                }
            },
        }
    }

    /// The timer from [`poll_timeout`](Self::poll_timeout) is due (or `now`
    /// is past it).
    pub(crate) fn on_timer(&mut self, now: Instant, mut ctx: Ctx<'_>) -> Vec<Action> {
        if self.is_settled() || self.timer.is_none_or(|at| at > now) {
            return Vec::new();
        }
        self.timer = None;
        match self.policy.clone() {
            Policy::Single => Vec::new(),
            Policy::Retry(_) => vec![self.start_attempt(true)],
            Policy::Hedging(policy) => {
                if self.hedging_stopped || self.counted >= policy.max_attempts() {
                    return self.fail_if_idle();
                }
                if ctx.throttler().is_some_and(|t| !t.allows_retry()) {
                    self.stop_hedging();
                    return self.fail_if_idle();
                }
                let action = self.start_attempt(true);
                if self.counted < policy.max_attempts() {
                    self.timer = Some(now + policy.hedging_delay());
                }
                vec![action]
            }
        }
    }

    /// The replay buffer overflowed: the call can't replay its request, so
    /// it commits to the earliest attempt in flight. With none in flight (a
    /// retry waiting out its backoff) it fails with the last attempt's
    /// status.
    pub(crate) fn on_buffer_overflow(&mut self) -> Vec<Action> {
        if self.is_settled() {
            return Vec::new();
        }
        self.timer = None;
        let earliest = self.in_flight_attempts().next();
        match earliest {
            Some(attempt) => self.commit(attempt),
            None => self.fail(),
        }
    }

    fn in_flight(&self, attempt: u32) -> bool {
        self.attempts.get(attempt as usize) == Some(&Phase::InFlight)
    }

    fn in_flight_attempts(&self) -> impl Iterator<Item = u32> + '_ {
        self.attempts
            .iter()
            .enumerate()
            .filter(|(_, p)| **p == Phase::InFlight)
            .map(|(i, _)| i as u32)
    }

    /// Whether an attempt that got as far as `reached` is retried
    /// transparently, using up the one retry of an unprocessed attempt.
    fn transparent_retry(&mut self, reached: Reached) -> bool {
        match reached {
            Reached::NotSent => true,
            Reached::Unprocessed if !self.used_unprocessed_retry => {
                self.used_unprocessed_retry = true;
                true
            }
            Reached::Unprocessed | Reached::Server => false,
        }
    }

    /// Starts a new attempt; `counted` unless it is a transparent retry,
    /// which stands in for the attempt before it and so has as many
    /// previous attempts.
    fn start_attempt(&mut self, counted: bool) -> Action {
        let attempt = self.attempts.len() as u32;
        let previous = self.counted.saturating_sub(u32::from(!counted));
        if counted {
            self.counted += 1;
        }
        self.attempts.push(Phase::InFlight);
        Action::Start { attempt, previous }
    }

    fn commit(&mut self, attempt: u32) -> Vec<Action> {
        self.committed = Some(attempt);
        self.timer = None;
        let mut actions = self.cancel_all_but(Some(attempt));
        actions.push(Action::Commit { attempt });
        actions
    }

    /// Cancels every attempt in flight but `keep`.
    fn cancel_all_but(&mut self, keep: Option<u32>) -> Vec<Action> {
        let cancel: Vec<u32> = self
            .in_flight_attempts()
            .filter(|a| Some(*a) != keep)
            .collect();
        cancel
            .into_iter()
            .map(|attempt| {
                self.attempts[attempt as usize] = Phase::Done;
                Action::Cancel { attempt }
            })
            .collect()
    }

    fn stop_hedging(&mut self) {
        self.hedging_stopped = true;
        self.timer = None;
    }

    /// Fails the call if no attempt is in flight; otherwise waits for them.
    fn fail_if_idle(&mut self) -> Vec<Action> {
        if self.in_flight_attempts().next().is_some() {
            return Vec::new();
        }
        self.fail()
    }

    fn fail(&mut self) -> Vec<Action> {
        self.failed = true;
        self.timer = None;
        let status = self
            .last_failure
            .take()
            .unwrap_or_else(|| Status::new(Code::Unavailable, "the call made no attempt"));
        vec![Action::Fail(status)]
    }
}

#[cfg(test)]
mod tests;
