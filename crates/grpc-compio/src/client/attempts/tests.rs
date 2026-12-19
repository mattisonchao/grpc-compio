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
    ServiceConfig::parse(&json).unwrap()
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

fn failed(code: Code) -> Ended {
    Ended::Failed {
        status: Status::new(code, format!("{code:?}")),
        reached: Reached::Server,
    }
}

fn failed_at(code: Code, reached: Reached) -> Ended {
    Ended::Failed {
        status: Status::new(code, format!("{code:?}")),
        reached,
    }
}

fn pushback(code: Code, value: &'static str) -> Ended {
    let mut status = Status::new(code, "pushed back");
    status
        .metadata_mut()
        .insert(Pushback::KEY, MetadataValue::from_static(value));
    Ended::Failed {
        status,
        reached: Reached::Server,
    }
}

fn start(attempt: u32, previous: u32) -> Action {
    Action::Start { attempt, previous }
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
    let out = a.on_ended(0, failed(Code::Unavailable), t0, ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert!(a.is_settled());
    // Nothing after the end.
    assert!(a.on_ended(0, Ended::Ok, t0, ctx()).is_empty());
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
        a.on_ended(0, failed(Code::Unavailable), t0, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), None);
    // Headers of an unknown attempt do nothing.
    assert!(a.on_headers(7).is_empty());
}

#[test]
fn ok_without_headers_commits_and_refills_the_bucket() {
    let t0 = Instant::now();
    let mut t = throttler(10);
    t.record_failure();
    let mut a = Attempts::new(retry(3));
    a.start(t0);
    assert_eq!(
        a.on_ended(0, Ended::Ok, t0, with(&mut t)),
        [Action::Commit { attempt: 0 }]
    );
    assert_eq!(t.tokens(), 9.5);
}

#[test]
fn committed_success_refills_the_bucket() {
    let t0 = Instant::now();
    let mut t = throttler(10);
    t.record_failure();
    let mut a = Attempts::new(retry(3));
    a.start(t0);
    a.on_headers(0);
    assert!(a.on_ended(0, Ended::Ok, t0, with(&mut t)).is_empty());
    assert_eq!(t.tokens(), 9.5);
}

#[test]
fn retries_back_off_then_exhaust() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(3));
    assert_eq!(a.start(t0), [start(0, 0)]);

    // Attempt 0 fails retryably: attempt 1 after 1s.
    assert!(
        a.on_ended(0, failed(Code::Unavailable), t0, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), Some(t0 + ms(1000)));
    assert!(a.on_timer(t0 + ms(999), ctx()).is_empty(), "not yet");
    let t1 = t0 + ms(1000);
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);
    assert_eq!(a.poll_timeout(), None);

    // Attempt 1 fails: attempt 2 after 2s (multiplier 2).
    assert!(
        a.on_ended(1, failed(Code::Unavailable), t1, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), Some(t1 + ms(2000)));
    let t2 = t1 + ms(2000);
    assert_eq!(a.on_timer(t2, ctx()), [start(2, 2)]);

    // Attempt 2 fails: maxAttempts reached.
    let out = a.on_ended(2, failed(Code::Unavailable), t2, ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert_eq!(a.started(), 3);
}

#[test]
fn non_retryable_status_fails_at_once() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(5));
    a.start(t0);
    let out = a.on_ended(0, failed(Code::PermissionDenied), t0, ctx());
    assert_eq!(fail_code(&out), Some(Code::PermissionDenied));
}

#[test]
fn pushback_sets_the_delay_or_stops() {
    let t0 = Instant::now();
    let mut a = Attempts::new(retry(5));
    a.start(t0);
    assert!(
        a.on_ended(0, pushback(Code::Unavailable, "250"), t0, ctx())
            .is_empty()
    );
    assert_eq!(a.poll_timeout(), Some(t0 + ms(250)));
    let t1 = t0 + ms(250);
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);

    // Pushback resets the backoff: the next ordinary retry waits the
    // initial 1s again.
    a.on_ended(1, failed(Code::Unavailable), t1, ctx());
    assert_eq!(a.poll_timeout(), Some(t1 + ms(1000)));
    let t2 = t1 + ms(1000);
    a.on_timer(t2, ctx());

    // A negative pushback stops even a retryable status.
    let out = a.on_ended(2, pushback(Code::Unavailable, "-1"), t2, ctx());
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
        a.on_ended(0, failed(Code::Unavailable), t0, with(&mut t))
            .is_empty()
    );
    assert_eq!(t.tokens(), 3.0);
    let t1 = a.poll_timeout().unwrap();
    assert_eq!(a.on_timer(t1, with(&mut t)), [start(1, 1)]);
    let out = a.on_ended(1, failed(Code::Unavailable), t1, with(&mut t));
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert_eq!(t.tokens(), 2.0);
}

#[test]
fn transparent_retries() {
    let t0 = Instant::now();
    let mut a = Attempts::new(Policy::Single);
    a.start(t0);
    // Never sent: retried at once, as often as it happens, not counted.
    for attempt in 0..3 {
        assert_eq!(
            a.on_ended(
                attempt,
                failed_at(Code::Unavailable, Reached::NotSent),
                t0,
                ctx()
            ),
            [start(attempt + 1, 0)]
        );
    }
    // Unprocessed by the server: retried once.
    assert_eq!(
        a.on_ended(
            3,
            failed_at(Code::Unavailable, Reached::Unprocessed),
            t0,
            ctx()
        ),
        [start(4, 0)]
    );
    let out = a.on_ended(
        4,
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
    a.on_ended(0, failed(Code::Unavailable), t0, ctx());
    let t1 = a.poll_timeout().unwrap();
    assert_eq!(a.on_timer(t1, ctx()), [start(1, 1)]);
    // Attempt 1 never left: its stand-in is attempt 2, still the second
    // counted attempt, with one previous attempt.
    assert_eq!(
        a.on_ended(1, failed_at(Code::Unavailable, Reached::NotSent), t1, ctx()),
        [start(2, 1)]
    );
    let out = a.on_ended(2, failed(Code::Unavailable), t1, ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable), "maxAttempts 2");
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
    assert!(a.on_ended(0, Ended::Ok, t0 + ms(300), ctx()).is_empty());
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
        a.on_ended(0, failed(Code::Unavailable), t1, ctx()),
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
        a.on_ended(0, pushback(Code::Unavailable, "50"), t0, ctx())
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
    let out = a.on_ended(1, failed(Code::InvalidArgument), t0 + ms(150), ctx());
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
        a.on_ended(0, failed(Code::Unavailable), t0 + ms(150), ctx())
            .is_empty()
    );
    let out = a.on_ended(1, failed(Code::Unavailable), t0 + ms(160), ctx());
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
}

#[test]
fn hedging_stop_pushback_waits_for_attempts_in_flight() {
    let t0 = Instant::now();
    let mut a = Attempts::new(hedging(5, "0.1s"));
    a.start(t0);
    a.on_timer(t0 + ms(100), ctx());
    assert!(
        a.on_ended(0, pushback(Code::Unavailable, "-1"), t0 + ms(120), ctx())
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
    let out = a.on_ended(0, failed(Code::Unavailable), t0 + ms(10), with(&mut t));
    assert_eq!(fail_code(&out), Some(Code::Unavailable));

    // A bucket already low holds back the next scheduled attempt.
    let mut a = Attempts::new(hedging(3, "0.1s"));
    a.start(t0);
    assert!(a.on_timer(t0 + ms(100), with(&mut t)).is_empty());
    assert_eq!(a.poll_timeout(), None);
    let out = a.on_ended(0, failed(Code::Unavailable), t0 + ms(150), with(&mut t));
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
        a.on_buffer_overflow(),
        [Action::Cancel { attempt: 1 }, Action::Commit { attempt: 0 }]
    );
    assert_eq!(a.poll_timeout(), None);

    // A retry waiting out its backoff can't be replayed: it fails.
    let mut a = Attempts::new(retry(3));
    a.start(t0);
    a.on_ended(0, failed(Code::Unavailable), t0, ctx());
    let out = a.on_buffer_overflow();
    assert_eq!(fail_code(&out), Some(Code::Unavailable));
    assert_eq!(a.poll_timeout(), None);
    assert!(a.on_buffer_overflow().is_empty());
}
