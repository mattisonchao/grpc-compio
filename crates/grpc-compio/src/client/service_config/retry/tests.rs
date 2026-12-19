use std::time::Duration;

use super::super::policy::CodeSet;
use super::*;
use crate::metadata::MetadataValue;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn retry_policy(max_attempts: u32, initial_ms: u64, max_ms: u64, multiplier: f64) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        initial_backoff: ms(initial_ms),
        max_backoff: ms(max_ms),
        backoff_multiplier: multiplier,
        retryable_status_codes: [Code::Unavailable].into_iter().collect(),
    }
}

fn throttling(max_tokens: u32, milli_ratio: u32) -> super::super::RetryThrottling {
    super::super::RetryThrottling {
        max_milli_tokens: max_tokens * 1000,
        milli_token_ratio: milli_ratio,
    }
}

/// gRFC A6 "Exponential backoff": `min(initialBackoff *
/// backoffMultiplier^n, maxBackoff) * random(0.8, 1.2)`, so the delay may
/// fall below initialBackoff or above maxBackoff.
#[test]
fn backoff() {
    let doubling = retry_policy(5, 1000, 5000, 2.0);
    let halving = retry_policy(5, 1000, 5000, 0.5);
    let grpc_example = retry_policy(5, 1000, 120_000, 1.6);
    // (policy, n, jitter, want)
    let cases = [
        (&doubling, 0, 0.5, ms(1000)),
        (&doubling, 0, 0.0, ms(800)),
        (&doubling, 0, 1.0, ms(1200)),
        (&doubling, 1, 0.5, ms(2000)),
        (&doubling, 2, 0.5, ms(4000)),
        (&doubling, 2, 1.0, ms(4800)),
        (&doubling, 3, 0.5, ms(5000)),
        (&doubling, 3, 0.0, ms(4000)),
        (&doubling, 3, 1.0, ms(6000)),
        (&doubling, 100, 0.5, ms(5000)),
        (&doubling, u32::MAX, 0.5, ms(5000)),
        // Jitter outside [0, 1) is clamped.
        (&doubling, 0, -3.0, ms(800)),
        (&doubling, 0, 7.0, ms(1200)),
        (&halving, 1, 0.5, ms(500)),
        (&halving, 3, 0.5, ms(125)),
        (&grpc_example, 1, 0.5, ms(1600)),
        (&grpc_example, 2, 0.5, ms(2560)),
        (&grpc_example, 20, 0.5, ms(120_000)),
    ];
    for (policy, n, jitter, want) in cases {
        let got = policy.backoff(n, jitter);
        // f64 seconds may land a nanosecond off.
        let off = got.abs_diff(want);
        assert!(
            off <= Duration::from_nanos(1),
            "backoff({n}, {jitter}) = {got:?}, want {want:?}"
        );
    }
}

/// gRFC A6 "Pushback": a signed 32-bit millisecond count; negative or
/// unparseable means not to retry. grpc-go also refuses several values.
#[test]
fn pushback_values() {
    let retry = |n| Some(Pushback::RetryAfter(ms(n)));
    let stop = Some(Pushback::DoNotRetry);
    let cases: [(&[&str], Option<Pushback>); 12] = [
        (&[], None),
        (&["0"], retry(0)),
        (&["100"], retry(100)),
        (&["2147483647"], retry(2_147_483_647)),
        (&["2147483648"], stop),
        (&["-1"], stop),
        (&["-2147483648"], stop),
        (&[""], stop),
        (&["abc"], stop),
        (&["1.5"], stop),
        (&[" 10"], stop),
        (&["10", "20"], stop),
    ];
    for (values, want) in cases {
        let got = Pushback::from_values(values.iter().map(|v| v.as_bytes()));
        assert_eq!(got, want, "{values:?}");
    }

    let mut trailers = MetadataMap::new();
    assert_eq!(Pushback::from_metadata(&trailers), None);
    trailers.insert(Pushback::KEY, MetadataValue::from_static("250"));
    assert_eq!(Pushback::from_metadata(&trailers), retry(250));
    trailers.append(Pushback::KEY, MetadataValue::from_static("1"));
    assert_eq!(Pushback::from_metadata(&trailers), stop);
}

/// One failed attempt in a [`retry_decisions`] scenario.
struct Step {
    code: Code,
    pushback: Option<Pushback>,
    want: RetryDecision,
    /// Tokens left afterwards, when throttled.
    tokens: Option<f64>,
}

fn step(code: Code, pushback: Option<Pushback>, want: RetryDecision) -> Step {
    Step {
        code,
        pushback,
        want,
        tokens: None,
    }
}

fn run_retry(policy: &RetryPolicy, mut throttler: Option<RetryThrottler>, steps: &[Step]) {
    let mut state = RetryState::new();
    for (i, s) in steps.iter().enumerate() {
        let got = state.on_failure(policy, s.code, s.pushback, throttler.as_mut(), 0.5);
        assert_eq!(got, s.want, "step {i}");
        if let Some(tokens) = s.tokens {
            assert_eq!(throttler.as_ref().unwrap().tokens(), tokens, "step {i}");
        }
    }
}

/// gRFC A6 "Retry policy", "Pushback" and "Throttling" rules, step by
/// step.
#[test]
fn retry_decisions() {
    use RetryDecision::*;
    let policy = retry_policy(4, 1000, 10_000, 2.0);
    let unavailable = |pushback, want| step(Code::Unavailable, pushback, want);

    // Backoff grows; pushback sets the delay and restarts the backoff; the
    // fourth attempt is the last.
    run_retry(
        &policy,
        None,
        &[
            unavailable(None, RetryAfter(ms(1000))),
            unavailable(Some(Pushback::RetryAfter(ms(300))), RetryAfter(ms(300))),
            unavailable(None, RetryAfter(ms(1000))),
            unavailable(None, AttemptsExhausted),
        ],
    );
    run_retry(
        &policy,
        None,
        &[
            unavailable(None, RetryAfter(ms(1000))),
            unavailable(None, RetryAfter(ms(2000))),
            unavailable(None, RetryAfter(ms(4000))),
            unavailable(None, AttemptsExhausted),
        ],
    );
    // Only listed codes are retried, pushback or not.
    run_retry(&policy, None, &[step(Code::Internal, None, NotRetryable)]);
    run_retry(
        &policy,
        None,
        &[step(
            Code::Internal,
            Some(Pushback::RetryAfter(ms(1))),
            NotRetryable,
        )],
    );
    // Pushback saying not to retry wins over a retryable code.
    run_retry(
        &policy,
        None,
        &[unavailable(Some(Pushback::DoNotRetry), PushbackStop)],
    );

    // Which failures take a token: retryable codes (even on the last
    // attempt) and pushback stops, but not other codes.
    let with_tokens = |code, pushback, want, tokens| Step {
        code,
        pushback,
        want,
        tokens: Some(tokens),
    };
    run_retry(
        &retry_policy(2, 1000, 1000, 1.0),
        Some(RetryThrottler::new(throttling(10, 100))),
        &[
            with_tokens(Code::Internal, None, NotRetryable, 10.0),
            with_tokens(Code::Unavailable, None, RetryAfter(ms(1000)), 9.0),
            with_tokens(Code::Unavailable, None, AttemptsExhausted, 8.0),
            with_tokens(
                Code::Internal,
                Some(Pushback::DoNotRetry),
                PushbackStop,
                7.0,
            ),
            with_tokens(Code::Unavailable, None, AttemptsExhausted, 6.0),
            with_tokens(Code::Unavailable, None, Throttled, 5.0),
        ],
    );
}

/// grpc-go test/retry_test.go (`TestRetryThrottling`) again, driven
/// through [`RetryState`]: the same calls, statuses and server attempts as
/// the throttler's own port of it.
#[test]
fn go_retry_throttling_through_retry_state() {
    const OK_ATTEMPTS: [u32; 10] = [0, 3, 6, 10, 11, 12, 13, 14, 16, 18];
    let policy = retry_policy(4, 10, 10, 1.0);
    // (maxTokens update before the call, call succeeds, last server attempt)
    let cases = [
        (None, true, 0),
        (None, true, 3),
        (None, true, 6),
        (None, false, 8),
        (None, false, 9),
        (None, true, 10),
        (Some(10), true, 11),
        (None, true, 12),
        (None, true, 13),
        (None, true, 14),
        (None, true, 16),
        (None, false, 17),
        (Some(20), true, 18),
        (None, false, 22),
    ];
    let mut throttler = RetryThrottler::new(throttling(10, 500));
    let mut next_attempt = 0;
    for (i, (update, want_ok, want_last)) in cases.into_iter().enumerate() {
        if let Some(max) = update {
            throttler.update(throttling(max, 500));
        }
        let mut state = RetryState::new();
        let ok = loop {
            let n = next_attempt;
            next_attempt += 1;
            if OK_ATTEMPTS.contains(&n) {
                throttler.record_success();
                break true;
            }
            let decision =
                state.on_failure(&policy, Code::Unavailable, None, Some(&mut throttler), 0.5);
            if !matches!(decision, RetryDecision::RetryAfter(_)) {
                break false;
            }
        };
        assert_eq!((ok, next_attempt - 1), (want_ok, want_last), "call {i}");
    }
}

/// gRFC A6 "Hedging policy" and the pushback table: fatal codes end the
/// call, pushback stops or delays the next attempt, and throttling stops
/// hedging.
#[test]
fn hedging_decisions() {
    use HedgingDecision::*;
    let policy = HedgingPolicy {
        max_attempts: 5,
        hedging_delay: ms(500),
        non_fatal_status_codes: [Code::Unavailable].into_iter().collect::<CodeSet>(),
    };
    let mut throttler = RetryThrottler::new(throttling(10, 500));
    // (code, pushback, want, tokens after)
    let cases = [
        (Code::Unavailable, None, SendNextAfter(Duration::ZERO), 9.0),
        (
            Code::Unavailable,
            Some(Pushback::RetryAfter(ms(200))),
            SendNextAfter(ms(200)),
            8.0,
        ),
        (
            Code::Unavailable,
            Some(Pushback::DoNotRetry),
            StopHedging,
            7.0,
        ),
        (Code::Internal, None, Fail, 7.0),
        (Code::Internal, Some(Pushback::RetryAfter(ms(1))), Fail, 7.0),
        (Code::Internal, Some(Pushback::DoNotRetry), Fail, 6.0),
        (Code::Unavailable, None, StopHedging, 5.0),
        (
            Code::Unavailable,
            Some(Pushback::RetryAfter(ms(1))),
            StopHedging,
            4.0,
        ),
    ];
    for (i, (code, pushback, want, tokens)) in cases.into_iter().enumerate() {
        assert_eq!(
            policy.on_failure(code, pushback, Some(&mut throttler)),
            want,
            "case {i}"
        );
        assert_eq!(throttler.tokens(), tokens, "case {i}");
    }
    assert_eq!(
        policy.on_failure(Code::Unavailable, None, None),
        SendNextAfter(Duration::ZERO)
    );
}
