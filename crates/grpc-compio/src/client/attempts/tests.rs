//! Exact event sequences through [`Attempts`], with fake times.

use std::time::{Duration, Instant};

use super::*;
use crate::client::service_config::ServiceConfig;
use crate::metadata::MetadataValue;

const PATH: &str = "/test.Svc/Call";

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A service config whose one method has `policy` (a `retryPolicy` or
/// `hedgingPolicy` JSON object) and, if given, `retryThrottling`.
fn config(policy: &str, throttling: Option<&str>) -> ServiceConfig {
    let throttling = throttling.map_or(String::new(), |t| format!(r#", "retryThrottling": {t}"#));
    let json = format!(
        r#"{{"methodConfig": [{{"name": [{{"service": "test.Svc"}}], {policy}}}]{throttling}}}"#
    );
    json.parse::<ServiceConfig>().unwrap()
}

fn retry(max_attempts: u32) -> Policy {
    let c = config(
        &format!(
            r#""retryPolicy": {{"maxAttempts": {max_attempts}, "initialBackoff": "1s",
                "maxBackoff": "10s", "backoffMultiplier": 2,
                "retryableStatusCodes": ["UNAVAILABLE"]}}"#
        ),
        None,
    );
    Policy::Retry(
        c.method_config(PATH)
            .unwrap()
            .retry_policy()
            .unwrap()
            .clone(),
    )
}

fn hedging(max_attempts: u32, delay: &str) -> Policy {
    let c = config(
        &format!(
            r#""hedgingPolicy": {{"maxAttempts": {max_attempts}, "hedgingDelay": "{delay}",
                "nonFatalStatusCodes": ["UNAVAILABLE"]}}"#
        ),
        None,
    );
    Policy::Hedging(
        c.method_config(PATH)
            .unwrap()
            .hedging_policy()
            .unwrap()
            .clone(),
    )
}

fn throttler(max_tokens: u32) -> RetryThrottler {
    let c = config(
        r#""retryPolicy": {"maxAttempts": 2, "initialBackoff": "1s", "maxBackoff": "1s",
            "backoffMultiplier": 1, "retryableStatusCodes": ["UNAVAILABLE"]}"#,
        Some(&format!(
            r#"{{"maxTokens": {max_tokens}, "tokenRatio": 0.5}}"#
        )),
    );
    RetryThrottler::new(*c.retry_throttling().unwrap())
}

/// No throttling, jitter 0.5 (no jitter).
fn ctx() -> Ctx<'static> {
    Ctx {
        throttler: None,
        jitter: 0.5,
    }
}

fn with(t: &mut RetryThrottler) -> Ctx<'_> {
    Ctx {
        throttler: Some(t),
        jitter: 0.5,
    }
}

fn failed(code: Code) -> Failure {
    Failure {
        status: Status::new(code, format!("{code:?}")),
        reached: Reached::Server,
    }
}

fn failed_at(code: Code, reached: Reached) -> Failure {
    Failure {
        status: Status::new(code, format!("{code:?}")),
        reached,
    }
}

fn pushback(code: Code, value: &'static str) -> Failure {
    let mut status = Status::new(code, "pushed back");
    status
        .metadata_mut()
        .insert(Pushback::KEY, MetadataValue::from_static(value));
    Failure {
        status,
        reached: Reached::Server,
    }
}

fn start(attempt: u32, previous: u32) -> Action {
    Action::Start {
        attempt,
        previous,
        transparent: false,
    }
}

/// A transparent retry.
fn again(attempt: u32, previous: u32) -> Action {
    Action::Start {
        attempt,
        previous,
        transparent: true,
    }
}

fn fail_code(actions: &[Action]) -> Option<Code> {
    match actions {
        [Action::Fail(status)] => Some(status.code()),
        _ => None,
    }
}

#[test]
fn single_attempt_fails_with_its_status() {
    let t0 = Instant::now();
    let mut a = Attempts::new(Policy::Single);
    assert_eq!(a.start(t0), [start(0, 0)]);
    assert_eq!(a.poll_timeout(), None);
    let out = a.on_failed(0, failed(Code::Unavailable), t0, ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert!(a.is_settled());
    // Nothing after the end.
    assert!(a.on_failed(0, failed(Code::Internal), t0, ctx()).is_empty());
    assert!(a.on_timer(t0 + ms(10_000), ctx()).is_empty());
}

#[test]
fn headers_commit() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(3));
    a.start(t0);
    assert_eq!(a.on_headers(0), [Action::Commit { attempt: 0 }]);
    assert_eq!(a.committed(), Some(0));
    // A committed attempt that then fails is final: no retry.
    assert!(
        a.on_failed(0, failed(Code::Unavailable), t0, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), None);
    // Headers of an unknown attempt do nothing.
    assert!(a.on_headers(7).is_empty());
}

#[test]
fn retries_back_off_then_exhaust() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(3));
    assert_eq!(a.start(t0), [start(0, 0)]);

    // Attempt 0 fails retryably: attempt 1 after 1s.
    assert!(
        a.on_failed(0, failed(Code::Unavailable), t0, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), Some(t0 + ms(1000)));
    assert!(a.on_timer(t0 + ms(999), ctx()).is_empty(), "not yet");
    let t1 = t0 + ms(1000);
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);
    assert_eq!(a.poll_timeout(), None);

    // Attempt 1 fails: attempt 2 after 2s (multiplier 2).
    assert!(
        a.on_failed(1, failed(Code::Unavailable), t1, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), Some(t1 + ms(2000)));
    let t2 = t1 + ms(2000);
    assert_eq!(a.on_timer(t2, ctx()), [start(2, 2)]);

    // Attempt 2 fails: maxAttempts reached.
    let out = a.on_failed(2, failed(Code::Unavailable), t2, ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert_eq!(a.started(), 3);
}

#[test]
fn non_retryable_status_fails_at_once() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(5));
    a.start(t0);
    let out = a.on_failed(0, failed(Code::PermissionDenied), t0, ctx());
    assert_eq!(fail_code(&out), Some(Code::PermissionDenied));
}

#[test]
fn pushback_sets_the_delay_or_stops() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(5));
    a.start(t0);
    assert!(
        a.on_failed(0, pushback(Code::Unavailable, "250"), t0, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), Some(t0 + ms(250)));
    let t1 = t0 + ms(250);
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);

    // Pushback resets the backoff: the next ordinary retry waits the
    // initial 1s again.
    a.on_failed(1, failed(Code::Unavailable), t1, ctx());
    assert_eq!(a.poll_timeout(), Some(t1 + ms(1000)));
    let t2 = t1 + ms(1000);
    a.on_timer(t2, ctx());

    // A negative pushback stops even a retryable status.
    let out = a.on_failed(2, pushback(Code::Unavailable, "-1"), t2, ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
}

#[test]
fn throttling_holds_retries_back() {
    let t0 = Instant::now();
    // maxTokens 4: one failure leaves 3 (> 2, retry), the next 2 (stop).
    let mut t = throttler(4);
    let mut a = Attempts::new(retry(5));
    a.start(t0);
    assert!(
        a.on_failed(0, failed(Code::Unavailable), t0, with(&mut t))
            .is_empty()
    );
    assert_eq!(t.tokens(), 3.0);
    let t1 = a.poll_timeout().unwrap();
    assert_eq!(a.on_timer(t1, with(&mut t)), [start(1, 1)]);
    let out = a.on_failed(1, failed(Code::Unavailable), t1, with(&mut t));
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert_eq!(t.tokens(), 2.0);
}

#[test]
fn an_unprocessed_attempt_is_retried_once_transparently() {
    let t0 = Instant::now();
    let mut a = Attempts::new(Policy::Single);
    a.start(t0);
    // Refused unprocessed: retried at once, not counted.
    assert_eq!(
        a.on_failed(
            0,
            failed_at(Code::Unavailable, Reached::Unprocessed),
            t0,
            ctx()
        ),
        [again(1, 0)]
    );
    // Once per call.
    let out = a.on_failed(
        1,
        failed_at(Code::Unavailable, Reached::Unprocessed),
        t0,
        ctx(),
    );
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
}

#[test]
fn a_transparent_retry_does_not_use_up_an_attempt() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(2));
    a.start(t0);
    a.on_failed(0, failed(Code::Unavailable), t0, ctx());
    let t1 = a.poll_timeout().unwrap();
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);
    // Attempt 1 was refused unprocessed: its stand-in is attempt 2, still
    // the second counted attempt, with one previous attempt.
    assert_eq!(
        a.on_failed(
            1,
            failed_at(Code::Unavailable, Reached::Unprocessed),
            t1,
            ctx()
        ),
        [again(2, 1)]
    );
    let out = a.on_failed(2, failed(Code::Unavailable), t1, ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable), "maxAttempts 2");
    assert_eq!(a.started(), 3);
}

#[test]
fn hedging_sends_every_delay_and_commits_to_the_first_headers() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(3, "0.1s"));
    assert_eq!(a.start(t0), [start(0, 0)]);
    assert_eq!(a.poll_timeout(), Some(t0 + ms(100)));
    assert_eq!(a.on_timer(t0 + ms(100), ctx()), [start(1, 1)]);
    assert_eq!(a.poll_timeout(), Some(t0 + ms(200)));
    assert_eq!(a.on_timer(t0 + ms(200), ctx()), [start(2, 2)]);
    assert_eq!(a.poll_timeout(), None, "all three sent");

    // Attempt 1 answers first: the others are cancelled.
    assert_eq!(
        a.on_headers(1),
        [
            Action::Cancel { attempt: 0 },
            Action::Cancel { attempt: 2 },
            Action::Commit { attempt: 1 },
        ]
    );
    // Late events from the cancelled attempts change nothing.
    assert!(a.on_headers(2).is_empty());
    assert!(
        a.on_failed(0, failed(Code::Unavailable), t0 + ms(300), ctx())
            .is_empty()
    );
}

#[test]
fn hedging_non_fatal_failure_sends_the_next_at_once() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(3, "1s"));
    a.start(t0);
    // Attempt 0 fails non-fatally before the delay: attempt 1 goes now,
    // and attempt 2 a delay after it.
    let t1 = t0 + ms(300);
    assert_eq!(
        a.on_failed(0, failed(Code::Unavailable), t1, ctx()),
        [start(1, 1)]
    );
    assert_eq!(a.poll_timeout(), Some(t1 + ms(1000)));
}

#[test]
fn hedging_pushback_delays_the_next() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(3, "1s"));
    a.start(t0);
    assert!(
        a.on_failed(0, pushback(Code::Unavailable, "50"), t0, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), Some(t0 + ms(50)));
    assert_eq!(a.on_timer(t0 + ms(50), ctx()), [start(1, 1)]);
}

#[test]
fn hedging_fatal_failure_cancels_the_rest() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(3, "0.1s"));
    a.start(t0);
    a.on_timer(t0 + ms(100), ctx());
    let out = a.on_failed(1, failed(Code::InvalidArgument), t0 + ms(150), ctx());
    assert_eq!(out.len(), 2);
    assert_eq!(out[0], Action::Cancel { attempt: 0 });
    assert!(matches!(&out[1], Action::Fail(s) if s.code() == Code::InvalidArgument));
    assert_eq!(a.poll_timeout(), None);
}

#[test]
fn hedging_fails_after_the_last_attempt_fails() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(2, "0.1s"));
    a.start(t0);
    a.on_timer(t0 + ms(100), ctx());
    // One fails: wait for the other.
    assert!(
        a.on_failed(0, failed(Code::Unavailable), t0 + ms(150), ctx())
            .is_empty()
    );
    let out = a.on_failed(1, failed(Code::Unavailable), t0 + ms(160), ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
}

#[test]
fn hedging_stop_pushback_waits_for_attempts_in_flight() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(5, "0.1s"));
    a.start(t0);
    a.on_timer(t0 + ms(100), ctx());
    assert!(
        a.on_failed(0, pushback(Code::Unavailable, "-1"), t0 + ms(120), ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), None, "no more hedges");
    assert_eq!(
        a.on_headers(1),
        [Action::Commit { attempt: 1 }],
        "the one in flight may still win"
    );
}

#[test]
fn hedging_throttled() {
    let t0 = Instant::now();
    // maxTokens 2: any failure leaves 1, which stops hedging.
    let mut t = throttler(2);
    let mut a = Attempts::new(hedging(3, "0.1s"));
    a.start(t0);
    let out = a.on_failed(0, failed(Code::Unavailable), t0 + ms(10), with(&mut t));
    assert_eq!(fail_code(&out), Some(Code::Unavailable));

    // A bucket already low holds back the next scheduled attempt.
    let mut a = Attempts::new(hedging(3, "0.1s"));
    a.start(t0);
    assert!(a.on_timer(t0 + ms(100), with(&mut t)).is_empty());
    assert_eq!(a.poll_timeout(), None);
    let out = a.on_failed(0, failed(Code::Unavailable), t0 + ms(150), with(&mut t));
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
}

#[test]
fn buffer_overflow_commits() {
    let t0 = Instant::now();
    // Hedging: commit to the earliest attempt in flight.
    let mut a = Attempts::new(hedging(3, "0.1s"));
    a.start(t0);
    a.on_timer(t0 + ms(100), ctx());
    assert_eq!(
        a.on_buffer_overflow(t0 + ms(100)),
        [Action::Cancel { attempt: 1 }, Action::Commit { attempt: 0 }]
    );
    assert_eq!(a.poll_timeout(), None);

    // A retry waiting out its backoff can't be replayed: it fails.
    let mut a = Attempts::new(retry(3));
    a.start(t0);
    a.on_failed(0, failed(Code::Unavailable), t0, ctx());
    let out = a.on_buffer_overflow(t0);
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert_eq!(a.poll_timeout(), None);
    assert!(a.on_buffer_overflow(t0).is_empty());
}

/// What the call's attempts came to, failing if it reads the clock (no
/// gap is open).
fn settled_stats(a: &Attempts) -> RetryStats {
    a.stats(|| panic!("no gap open: the clock isn't needed"))
}

fn stats(retries: u32, transparent_retries: u32, hedges: u32, retry_delay: Duration) -> RetryStats {
    RetryStats {
        retries,
        transparent_retries,
        hedges,
        retry_delay,
    }
}

#[test]
fn a_single_attempt_has_no_retry_stats() {
    let t0 = Instant::now();
    let mut a = Attempts::new(Policy::Single);
    a.start(t0);
    a.on_headers(0);
    assert_eq!(settled_stats(&a), RetryStats::default());
}

#[test]
fn retries_count_and_their_backoff_is_the_delay() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(3));
    a.start(t0);
    a.on_failed(0, failed(Code::Unavailable), t0 + ms(10), ctx());
    let t1 = a.poll_timeout().unwrap();
    // Waiting out the backoff: the gap so far counts.
    assert_eq!(
        a.stats(|| t1 - ms(1)),
        stats(0, 0, 0, t1 - ms(1) - (t0 + ms(10)))
    );
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);
    a.on_failed(1, failed(Code::Unavailable), t1 + ms(5), ctx());
    let t2 = a.poll_timeout().unwrap();
    // The timer fires late: the attempt starts then.
    assert_eq!(a.on_timer(t2 + ms(3), ctx()), [start(2, 2)]);
    a.on_headers(2);
    let delay = (t1 - (t0 + ms(10))) + (t2 + ms(3) - (t1 + ms(5)));
    assert_eq!(settled_stats(&a), stats(2, 0, 0, delay));
}

#[test]
fn a_call_that_fails_waits_until_its_end() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(3));
    a.start(t0);
    a.on_failed(0, failed(Code::Unavailable), t0, ctx());
    // The call ends (its deadline, say) during the backoff.
    assert_eq!(a.stats(|| t0 + ms(30)), stats(0, 0, 0, ms(30)));
}

#[test]
fn transparent_retries_are_counted_apart() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(2));
    a.start(t0);
    let refused = failed_at(Code::Unavailable, Reached::Unprocessed);
    assert_eq!(a.on_failed(0, refused, t0 + ms(4), ctx()), [again(1, 0)]);
    assert_eq!(settled_stats(&a), stats(0, 1, 0, Duration::ZERO));
    a.on_failed(1, failed(Code::Unavailable), t0 + ms(6), ctx());
    let t1 = a.poll_timeout().unwrap();
    assert_eq!(a.on_timer(t1, ctx()), [start(2, 1)]);
    a.on_headers(2);
    assert_eq!(settled_stats(&a), stats(1, 1, 0, t1 - (t0 + ms(6))));
}

#[test]
fn hedges_count_and_overlap_is_no_delay() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(3, "1s"));
    a.start(t0);
    let t1 = a.poll_timeout().unwrap();
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);
    // Attempt 0 fails while 1 is in flight: no gap.
    a.on_failed(0, pushback(Code::Unavailable, "200"), t1 + ms(1), ctx());
    a.on_headers(1);
    assert_eq!(settled_stats(&a), stats(0, 0, 1, Duration::ZERO));
}

#[test]
fn a_hedge_held_back_by_pushback_is_delay() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(3, "1s"));
    a.start(t0);
    a.on_failed(0, pushback(Code::Unavailable, "200"), t0 + ms(10), ctx());
    let t1 = a.poll_timeout().unwrap();
    assert_eq!(t1, t0 + ms(210));
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);
    a.on_headers(1);
    assert_eq!(settled_stats(&a), stats(0, 0, 1, ms(200)));
}

#[test]
fn a_call_failed_at_once_has_no_delay() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(3));
    a.start(t0);
    let out = a.on_failed(0, failed(Code::PermissionDenied), t0 + ms(5), ctx());
    assert_eq!(fail_code(&out), Some(Code::PermissionDenied));
    assert_eq!(settled_stats(&a), RetryStats::default());

    // Out of attempts after a retry: the backoff counts, nothing after.
    let mut a = Attempts::new(retry(2));
    a.start(t0);
    a.on_failed(0, failed(Code::Unavailable), t0, ctx());
    let t1 = a.poll_timeout().unwrap();
    a.on_timer(t1, ctx());
    let out = a.on_failed(1, failed(Code::Unavailable), t1 + ms(5), ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert_eq!(settled_stats(&a), stats(1, 0, 0, t1 - t0));
}

/// An overflow before the first attempt fails the call: it has no status
/// of its own to fail with.
#[test]
fn a_buffer_overflow_before_any_attempt_fails_unavailable() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(2));
    let out = a.on_buffer_overflow(t0);
    assert_eq!(
        out,
        [Action::Fail(Status::new(
            Code::Unavailable,
            "the call made no attempt"
        ))]
    );
    assert!(a.is_settled());
}

/// `Action`s compare by kind and fields; failures by code and message.
#[test]
fn actions_compare_by_kind_and_failures_by_code_and_message() {
    let fail = |code, message: &str| Action::Fail(Status::new(code, message.to_owned()));
    assert_eq!(fail(Code::Internal, "x"), fail(Code::Internal, "x"));
    assert_ne!(fail(Code::Internal, "x"), fail(Code::Internal, "y"));
    assert_ne!(fail(Code::Internal, "x"), fail(Code::Unknown, "x"));
    assert_ne!(fail(Code::Internal, "x"), Action::Commit { attempt: 0 });
    assert_ne!(Action::Cancel { attempt: 0 }, Action::Commit { attempt: 0 });
}
