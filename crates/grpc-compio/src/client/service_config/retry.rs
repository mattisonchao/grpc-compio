//! The retry and hedging rules of gRFC A6 as pure state: what to do after
//! an attempt fails. Timers, randomness and the calls themselves stay with
//! the caller.

use std::time::Duration;

use super::{HedgingPolicy, RetryPolicy, RetryThrottler};
use crate::Code;
use crate::metadata::MetadataMap;

/// A server's answer about retrying, from the `grpc-retry-pushback-ms`
/// trailer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pushback {
    /// Retry after exactly this long.
    RetryAfter(Duration),
    /// Don't retry this call (a negative or unreadable value).
    DoNotRetry,
}

impl Pushback {
    /// The metadata key servers send pushback in.
    pub const KEY: &'static str = "grpc-retry-pushback-ms";

    /// Reads pushback from a response's trailers. `None` if there is none.
    pub fn from_metadata(trailers: &MetadataMap) -> Option<Pushback> {
        Self::from_values(
            trailers
                .get_all(Self::KEY)
                .iter()
                .map(|v| v.as_encoded_bytes()),
        )
    }

    /// Reads pushback from the values of `grpc-retry-pushback-ms`.
    ///
    /// The value is a signed 32-bit count of milliseconds; a negative or
    /// unreadable one means not to retry. Several values also mean not to
    /// retry, as in grpc-go.
    pub fn from_values<'a>(values: impl IntoIterator<Item = &'a [u8]>) -> Option<Pushback> {
        let mut values = values.into_iter();
        let first = values.next()?;
        if values.next().is_some() {
            return Some(Pushback::DoNotRetry);
        }
        let millis = std::str::from_utf8(first)
            .ok()
            .and_then(|s| s.parse::<i32>().ok());
        Some(match millis.and_then(|ms| u64::try_from(ms).ok()) {
            Some(ms) => Pushback::RetryAfter(Duration::from_millis(ms)),
            None => Pushback::DoNotRetry,
        })
    }
}

impl RetryPolicy {
    /// The delay before a retry: `min(initialBackoff * backoffMultiplier^n,
    /// maxBackoff)`, times a jitter factor between 0.8 and 1.2.
    ///
    /// `n` counts retries since the original attempt or the last pushback,
    /// from 0. `jitter` is a uniform random number in `[0, 1)`, which picks
    /// the factor; the caller supplies it so the result is reproducible.
    pub fn backoff(&self, n: u32, jitter: f64) -> Duration {
        let growth = self
            .backoff_multiplier
            .powi(i32::try_from(n).unwrap_or(i32::MAX));
        let base =
            (self.initial_backoff.as_secs_f64() * growth).min(self.max_backoff.as_secs_f64());
        let factor = 0.8 + 0.4 * jitter.clamp(0.0, 1.0);
        Duration::try_from_secs_f64(base * factor).unwrap_or(self.max_backoff)
    }
}

/// What to do after an attempt of a call under a [`RetryPolicy`] failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryDecision {
    /// Make another attempt after this delay.
    RetryAfter(Duration),
    /// The status is not one the policy retries.
    NotRetryable,
    /// The server's pushback said not to retry.
    PushbackStop,
    /// Retry throttling holds retries back.
    Throttled,
    /// The call has made `maxAttempts` attempts.
    AttemptsExhausted,
}

/// Where one call stands under its [`RetryPolicy`]: how many attempts it
/// has made, and the backoff step since the last pushback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryState {
    attempts: u32,
    retries_since_pushback: u32,
}

impl Default for RetryState {
    fn default() -> Self {
        Self::new()
    }
}

impl RetryState {
    /// The state of a call making its original attempt.
    pub fn new() -> Self {
        RetryState {
            attempts: 1,
            retries_since_pushback: 0,
        }
    }

    /// The attempts made or being made, counting the original.
    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Decides what follows an attempt that failed with `code` (not `Ok`)
    /// and the server's `pushback`, if any. On
    /// [`RetryAfter`](RetryDecision::RetryAfter) the state moves on to the
    /// next attempt.
    ///
    /// Failures that count for throttling (a retryable status, or pushback
    /// saying not to retry) take a token from `throttler`. `jitter` is a
    /// uniform random number in `[0, 1)` for [`RetryPolicy::backoff`].
    ///
    /// The checks run in grpc-go's order: pushback first, then the status,
    /// throttling and the attempt limit.
    pub fn on_failure(
        &mut self,
        policy: &RetryPolicy,
        code: Code,
        pushback: Option<Pushback>,
        throttler: Option<&mut RetryThrottler>,
        jitter: f64,
    ) -> RetryDecision {
        let mut throttler = throttler;
        let mut record_failure = || {
            throttler
                .as_deref_mut()
                .is_none_or(RetryThrottler::record_failure)
        };
        let delay = match pushback {
            Some(Pushback::DoNotRetry) => {
                record_failure();
                return RetryDecision::PushbackStop;
            }
            Some(Pushback::RetryAfter(delay)) => Some(delay),
            None => None,
        };
        if !policy.is_retryable(code) {
            return RetryDecision::NotRetryable;
        }
        if !record_failure() {
            return RetryDecision::Throttled;
        }
        if self.attempts >= policy.max_attempts {
            return RetryDecision::AttemptsExhausted;
        }
        let delay = match delay {
            Some(delay) => {
                self.retries_since_pushback = 0;
                delay
            }
            None => {
                let delay = policy.backoff(self.retries_since_pushback, jitter);
                self.retries_since_pushback += 1;
                delay
            }
        };
        self.attempts += 1;
        RetryDecision::RetryAfter(delay)
    }
}

/// What to do after one attempt of a hedged call failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HedgingDecision {
    /// Send the next hedged attempt, if any are left, after this delay
    /// (zero: now) instead of at its scheduled time. Later ones follow
    /// every `hedgingDelay` after it.
    SendNextAfter(Duration),
    /// Send no more attempts; wait for those already sent.
    StopHedging,
    /// The status is fatal: end the call with it and cancel the other
    /// attempts.
    Fail,
}

impl HedgingPolicy {
    /// Decides what follows a hedged attempt that failed with `code` (not
    /// `Ok`) and the server's `pushback`, if any, following gRFC A6's
    /// table. Failures that count for throttling take a token from
    /// `throttler`.
    ///
    /// Before sending each scheduled attempt, the caller also checks
    /// [`RetryThrottler::allows_retry`].
    pub fn on_failure(
        &self,
        code: Code,
        pushback: Option<Pushback>,
        throttler: Option<&mut RetryThrottler>,
    ) -> HedgingDecision {
        let non_fatal = self.is_non_fatal(code);
        let counts = non_fatal || pushback == Some(Pushback::DoNotRetry);
        let allowed = match throttler {
            Some(t) if counts => t.record_failure(),
            Some(t) => t.allows_retry(),
            None => true,
        };
        match pushback {
            _ if !non_fatal => HedgingDecision::Fail,
            Some(Pushback::DoNotRetry) => HedgingDecision::StopHedging,
            _ if !allowed => HedgingDecision::StopHedging,
            Some(Pushback::RetryAfter(delay)) => HedgingDecision::SendNextAfter(delay),
            None => HedgingDecision::SendNextAfter(Duration::ZERO),
        }
    }
}

#[cfg(test)]
mod tests;
