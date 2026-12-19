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
/// each core and updates it there. Tokens are kept in thousandths, so the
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
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(max_tokens: u32, milli_ratio: u32) -> RetryThrottling {
        RetryThrottling {
            max_milli_tokens: max_tokens * 1000,
            milli_token_ratio: milli_ratio,
        }
    }

    /// What happens before one call in [`go_retry_throttling`].
    #[derive(Clone, Copy)]
    enum Before {
        Nothing,
        /// A resolver update (or error) without a service config: the
        /// tokens stay.
        UpdateWithoutServiceConfig,
        /// A service config with this `maxTokens` (and tokenRatio 0.5).
        UpdateWithServiceConfig(u32),
    }

    /// From grpc-go test/retry_test.go (`TestRetryThrottling`): calls with
    /// maxAttempts 4 to a server that answers its n-th attempt OK for the
    /// listed n and UNAVAILABLE (retryable) otherwise, with maxTokens 10
    /// and tokenRatio 0.5. grpc-go checks the status and the server's
    /// attempt counter after each call; we also check the tokens. (Some of
    /// grpc-go's comments give other token counts; these follow its code.)
    #[test]
    fn go_retry_throttling() {
        const OK_ATTEMPTS: [u32; 10] = [0, 3, 6, 10, 11, 12, 13, 14, 16, 18];
        const MAX_ATTEMPTS: u32 = 4;
        // (before the call, call succeeds, last attempt index, tokens after)
        let cases: [(Before, bool, u32, f64); 14] = [
            (Before::Nothing, true, 0, 10.0),
            (Before::Nothing, true, 3, 8.5), // 10 - 2 failures + 0.5
            (Before::Nothing, true, 6, 7.0),
            (Before::Nothing, false, 8, 5.0), // retried once, then throttled
            (Before::UpdateWithoutServiceConfig, false, 9, 4.0),
            (Before::UpdateWithoutServiceConfig, true, 10, 4.5), // resolver error
            (Before::UpdateWithServiceConfig(10), true, 11, 5.0), // unchanged policy
            (Before::Nothing, true, 12, 5.5),
            (Before::Nothing, true, 13, 6.0),
            (Before::Nothing, true, 14, 6.5),
            (Before::Nothing, true, 16, 6.0),
            (Before::Nothing, false, 17, 5.0),
            (Before::UpdateWithServiceConfig(20), true, 18, 20.0), // changed policy
            (Before::Nothing, false, 22, 16.0),                    // all 3 retries allowed
        ];

        let mut throttler = RetryThrottler::new(policy(10, 500));
        let mut server_attempt = None::<u32>;
        for (i, (before, want_ok, want_attempt, want_tokens)) in cases.into_iter().enumerate() {
            match before {
                Before::Nothing | Before::UpdateWithoutServiceConfig => {}
                Before::UpdateWithServiceConfig(max) => throttler.update(policy(max, 500)),
            }
            let mut attempts = 0;
            let ok = loop {
                let n = server_attempt.map_or(0, |n| n + 1);
                server_attempt = Some(n);
                attempts += 1;
                if OK_ATTEMPTS.contains(&n) {
                    throttler.record_success();
                    break true;
                }
                // grpc-go takes the token before checking maxAttempts.
                if !throttler.record_failure() || attempts == MAX_ATTEMPTS {
                    break false;
                }
            };
            assert_eq!(ok, want_ok, "call {i}");
            assert_eq!(server_attempt, Some(want_attempt), "call {i}");
            assert_eq!(throttler.tokens(), want_tokens, "call {i}");
        }
    }

    /// gRFC A6: retries stop at or below maxTokens / 2, the bucket never
    /// goes below 0 or above maxTokens, and the ratio's thousandths are
    /// exact.
    #[test]
    fn bucket_arithmetic() {
        let mut t = RetryThrottler::new(policy(3, 100));
        assert!(t.allows_retry());
        assert!(t.record_failure()); // 2 > 1.5
        assert!(!t.record_failure()); // 1
        assert!(!t.record_failure()); // 0
        assert!(!t.record_failure()); // stays 0
        assert_eq!(t.tokens(), 0.0);
        for _ in 0..15 {
            t.record_success();
        }
        assert_eq!(t.tokens(), 1.5); // fifteen times 0.1, exactly
        assert!(!t.allows_retry()); // 1.5 is not above 1.5
        t.record_success();
        assert!(t.allows_retry());
        for _ in 0..100 {
            t.record_success();
        }
        assert_eq!(t.tokens(), 3.0);

        // An odd maxTokens: the threshold is 0.5.
        let mut t = RetryThrottler::new(policy(1, 1000));
        assert!(t.allows_retry());
        assert!(!t.record_failure());
    }

    #[test]
    fn update_resets_only_on_change() {
        let mut t = RetryThrottler::new(policy(10, 500));
        t.record_failure();
        t.update(policy(10, 500));
        assert_eq!(t.tokens(), 9.0);
        t.update(policy(10, 600));
        assert_eq!(t.tokens(), 10.0);
        assert_eq!(t.policy(), policy(10, 600));
    }
}
