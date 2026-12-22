//! The retry throttling token bucket of gRFC A6.

use super::RetryThrottling;

/// The retry throttling state for one server: a bucket of tokens that
/// failed calls drain and successful calls refill.
///
/// It starts full, at `maxTokens`. Each failure counted for throttling
/// takes one token, and each successful call adds `tokenRatio`, up to
/// `maxTokens`. While the bucket holds `maxTokens / 2` or fewer, calls are
/// not retried and no more hedged attempts are sent.
///
/// It is plain state with no locking: the client keeps one per server on
/// each slot and updates it there. Tokens are kept in thousandths, so the
/// arithmetic is exact.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryThrottler {
    policy: RetryThrottling,
    milli_tokens: u32,
}

impl RetryThrottler {
    /// A full bucket for `policy`.
    pub fn new(policy: RetryThrottling) -> Self {
        RetryThrottler {
            policy,
            milli_tokens: policy.max_milli_tokens,
        }
    }

    /// The policy this bucket follows.
    pub fn policy(&self) -> RetryThrottling {
        self.policy
    }

    /// The tokens left.
    pub fn tokens(&self) -> f64 {
        f64::from(self.milli_tokens) / 1000.0
    }

    /// Whether retries and hedged attempts may be sent now: the bucket
    /// holds more than half of `maxTokens`.
    pub fn allows_retry(&self) -> bool {
        u64::from(self.milli_tokens) * 2 > u64::from(self.policy.max_milli_tokens)
    }

    /// Counts a failed attempt: one that ended with a retryable (or, for
    /// hedging, non-fatal) status, or with pushback saying not to retry.
    /// Returns [`allows_retry`](Self::allows_retry) after taking the token.
    pub fn record_failure(&mut self) -> bool {
        self.milli_tokens = self.milli_tokens.saturating_sub(1000);
        self.allows_retry()
    }

    /// Counts a successful call.
    pub fn record_success(&mut self) {
        self.milli_tokens = self
            .milli_tokens
            .saturating_add(self.policy.milli_token_ratio)
            .min(self.policy.max_milli_tokens);
    }

    /// Applies a new service config's policy. The bucket starts again full
    /// if the policy changed, and keeps its tokens if it is the same.
    pub fn update(&mut self, policy: RetryThrottling) {
        if policy != self.policy {
            *self = RetryThrottler::new(policy);
        }
    }

    /// The bucket a channel uses once `policy` is in force, after
    /// `previous`, as gRPC C++ replaces its throttler on a new service
    /// config (retry_throttle.cc, `RetryThrottler::Create`): the same
    /// policy keeps the bucket, a new one starts with the same fraction of
    /// its tokens, and no policy drops it.
    pub(crate) fn follow(previous: Option<Self>, policy: Option<RetryThrottling>) -> Option<Self> {
        let policy = policy?;
        let Some(previous) = previous else {
            return Some(RetryThrottler::new(policy));
        };
        if previous.policy == policy {
            return Some(previous);
        }
        let milli_tokens = u64::from(previous.milli_tokens) * u64::from(policy.max_milli_tokens)
            / u64::from(previous.policy.max_milli_tokens);
        Some(RetryThrottler {
            policy,
            milli_tokens: u32::try_from(milli_tokens).unwrap_or(policy.max_milli_tokens),
        })
    }
}

#[cfg(test)]
mod tests;
