//! The retry, hedging and retry throttling policies of a service config
//! ([gRFC A6]).
//!
//! [gRFC A6]: https://github.com/grpc/proposal/blob/master/A6-client-retries.md

use std::fmt;
use std::time::Duration;

use serde_json::{Map, Value};

use super::json::{self, Errors, field};
use crate::Code;

/// The most attempts a retry or hedging policy may make, including the
/// original call. Configs asking for more get this many, as gRFC A6
/// requires.
pub const MAX_ATTEMPTS_LIMIT: u32 = 5;

/// A set of status codes.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct CodeSet(u32);

impl CodeSet {
    pub(super) fn insert(&mut self, code: Code) {
        self.0 |= 1 << code as u32;
    }

    pub(super) fn contains(self, code: Code) -> bool {
        self.0 & (1 << code as u32) != 0
    }

    pub(super) fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub(super) fn iter(self) -> impl Iterator<Item = Code> {
        (0..=16)
            .filter(move |&i| self.0 & (1 << i) != 0)
            .map(Code::from_i32)
    }
}

impl fmt::Debug for CodeSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

impl FromIterator<Code> for CodeSet {
    fn from_iter<I: IntoIterator<Item = Code>>(codes: I) -> Self {
        let mut set = CodeSet::default();
        codes.into_iter().for_each(|c| set.insert(c));
        set
    }
}

/// How a method's failed calls are retried (`retryPolicy`).
#[derive(Clone, Debug, PartialEq)]
pub struct RetryPolicy {
    pub(super) max_attempts: u32,
    pub(super) initial_backoff: Duration,
    pub(super) max_backoff: Duration,
    pub(super) backoff_multiplier: f64,
    pub(super) retryable_status_codes: CodeSet,
}

impl RetryPolicy {
    /// A retry policy built in code, as a service config's `retryPolicy`
    /// would give it: at most `max_attempts` attempts (counting the
    /// original; more than [`MAX_ATTEMPTS_LIMIT`] counts as the limit),
    /// backing off from `initial_backoff` by `backoff_multiplier` each retry
    /// up to `max_backoff`, after a status in `retryable_status_codes`.
    ///
    /// It checks what the JSON parser checks: at least two attempts,
    /// backoffs above zero, a positive finite multiplier, and at least one
    /// retryable code.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use grpc_compio::Code;
    /// use grpc_compio::client::service_config::RetryPolicy;
    ///
    /// let policy = RetryPolicy::new(
    ///     3,
    ///     Duration::from_millis(100),
    ///     Duration::from_secs(1),
    ///     2.0,
    ///     [Code::Unavailable],
    /// )?;
    /// assert!(policy.is_retryable(Code::Unavailable));
    /// # Ok::<(), grpc_compio::client::service_config::InvalidRetryPolicy>(())
    /// ```
    pub fn new(
        max_attempts: u32,
        initial_backoff: Duration,
        max_backoff: Duration,
        backoff_multiplier: f64,
        retryable_status_codes: impl IntoIterator<Item = Code>,
    ) -> Result<Self, InvalidRetryPolicy> {
        if max_attempts < 2 {
            return Err(InvalidRetryPolicy::TooFewAttempts(max_attempts));
        }
        if initial_backoff.is_zero() {
            return Err(InvalidRetryPolicy::ZeroInitialBackoff);
        }
        if max_backoff.is_zero() {
            return Err(InvalidRetryPolicy::ZeroMaxBackoff);
        }
        if !(backoff_multiplier.is_finite() && backoff_multiplier > 0.0) {
            return Err(InvalidRetryPolicy::BadMultiplier(backoff_multiplier));
        }
        let retryable_status_codes: CodeSet = retryable_status_codes.into_iter().collect();
        if retryable_status_codes.is_empty() {
            return Err(InvalidRetryPolicy::NoRetryableCodes);
        }
        Ok(RetryPolicy {
            max_attempts: max_attempts.min(MAX_ATTEMPTS_LIMIT),
            initial_backoff,
            max_backoff,
            backoff_multiplier,
            retryable_status_codes,
        })
    }

    /// The most attempts, counting the original call: from 2 up to
    /// [`MAX_ATTEMPTS_LIMIT`].
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// The backoff before the first retry, before jitter.
    pub fn initial_backoff(&self) -> Duration {
        self.initial_backoff
    }

    /// The largest backoff, before jitter.
    pub fn max_backoff(&self) -> Duration {
        self.max_backoff
    }

    /// How much the backoff grows after each retry.
    pub fn backoff_multiplier(&self) -> f64 {
        self.backoff_multiplier
    }

    /// The status codes a call may be retried after.
    pub fn retryable_status_codes(&self) -> impl Iterator<Item = Code> {
        self.retryable_status_codes.iter()
    }

    /// Whether a call that failed with `code` may be retried.
    pub fn is_retryable(&self, code: Code) -> bool {
        self.retryable_status_codes.contains(code)
    }
}

/// Why [`RetryPolicy::new`] refused a policy.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidRetryPolicy {
    /// A retry policy makes at least two attempts.
    #[error("a retry policy makes at least 2 attempts, not {0}")]
    TooFewAttempts(u32),
    /// The initial backoff must be greater than zero.
    #[error("the initial backoff must be greater than 0")]
    ZeroInitialBackoff,
    /// The largest backoff must be greater than zero.
    #[error("the largest backoff must be greater than 0")]
    ZeroMaxBackoff,
    /// The multiplier must be positive and finite.
    #[error("the backoff multiplier must be positive and finite, not {0}")]
    BadMultiplier(f64),
    /// At least one status code must be retryable.
    #[error("a retry policy needs at least one retryable status code")]
    NoRetryableCodes,
}

/// How a method's calls are hedged: sent again, while earlier attempts are
/// still pending, every `hedgingDelay` (`hedgingPolicy`).
#[derive(Clone, Debug, PartialEq)]
pub struct HedgingPolicy {
    pub(super) max_attempts: u32,
    pub(super) hedging_delay: Duration,
    pub(super) non_fatal_status_codes: CodeSet,
}

impl HedgingPolicy {
    /// The most attempts, counting the original call: from 2 up to
    /// [`MAX_ATTEMPTS_LIMIT`].
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// The time between sending one attempt and the next. Zero sends them
    /// all at once.
    pub fn hedging_delay(&self) -> Duration {
        self.hedging_delay
    }

    /// The status codes after which the other attempts carry on. Any other
    /// status ends the call with it.
    pub fn non_fatal_status_codes(&self) -> impl Iterator<Item = Code> {
        self.non_fatal_status_codes.iter()
    }

    /// Whether the other attempts carry on after one ends with `code`.
    pub fn is_non_fatal(&self, code: Code) -> bool {
        self.non_fatal_status_codes.contains(code)
    }
}

/// Limits retries and hedging while too many calls to a server fail
/// (`retryThrottling`). Kept in thousandths, as gRFC A6 reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryThrottling {
    pub(super) max_milli_tokens: u32,
    pub(super) milli_token_ratio: u32,
}

impl RetryThrottling {
    /// The size of the token bucket, in (0, 1000].
    pub fn max_tokens(&self) -> f64 {
        f64::from(self.max_milli_tokens) / 1000.0
    }

    /// The tokens each successful call adds back, to three decimal places.
    pub fn token_ratio(&self) -> f64 {
        f64::from(self.milli_token_ratio) / 1000.0
    }
}

/// The value in thousandths, dropping further decimals (gRFC A6: "0.5466
/// is treated as 0.546").
fn thousandths(value: f64) -> u64 {
    // The small bias keeps 0.546 (stored as 0.54599..) from becoming 545.
    (value * 1000.0 + 1e-6).floor() as u64
}

pub(super) fn read_retry_policy(
    value: &Value,
    path: &str,
    errors: &mut Errors,
) -> Option<RetryPolicy> {
    let policy = json::object(value, path, errors)?;
    let max_attempts = read_max_attempts(policy, path, errors);
    let backoff = |key, errors: &mut Errors| {
        let value = json::required(policy, key, path, errors)?;
        let path = field(path, key);
        let backoff = json::duration(value, &path, errors)?;
        if backoff.is_zero() {
            errors.add(&path, "must be greater than 0");
            return None;
        }
        Some(backoff)
    };
    let initial_backoff = backoff("initialBackoff", errors);
    let max_backoff = backoff("maxBackoff", errors);
    let backoff_multiplier =
        json::required(policy, "backoffMultiplier", path, errors).and_then(|value| {
            let path = field(path, "backoffMultiplier");
            let multiplier = json::number(value, &path, errors)?;
            if multiplier <= 0.0 {
                errors.add(&path, "must be greater than 0");
                return None;
            }
            Some(multiplier)
        });
    let codes_path = field(path, "retryableStatusCodes");
    let retryable_status_codes = json::required(policy, "retryableStatusCodes", path, errors)
        .and_then(|value| read_codes(value, &codes_path, errors))
        .and_then(|codes| {
            if codes.is_empty() {
                errors.add(&codes_path, "must be non-empty");
                return None;
            }
            Some(codes)
        });
    Some(RetryPolicy {
        max_attempts: max_attempts?,
        initial_backoff: initial_backoff?,
        max_backoff: max_backoff?,
        backoff_multiplier: backoff_multiplier?,
        retryable_status_codes: retryable_status_codes?,
    })
}

pub(super) fn read_hedging_policy(
    value: &Value,
    path: &str,
    errors: &mut Errors,
) -> Option<HedgingPolicy> {
    let policy = json::object(value, path, errors)?;
    let max_attempts = read_max_attempts(policy, path, errors);
    let hedging_delay = match json::get(policy, "hedgingDelay") {
        Some(value) => json::duration(value, &field(path, "hedgingDelay"), errors),
        None => Some(Duration::ZERO),
    };
    let non_fatal_status_codes = match json::get(policy, "nonFatalStatusCodes") {
        Some(value) => read_codes(value, &field(path, "nonFatalStatusCodes"), errors),
        None => Some(CodeSet::default()),
    };
    Some(HedgingPolicy {
        max_attempts: max_attempts?,
        hedging_delay: hedging_delay?,
        non_fatal_status_codes: non_fatal_status_codes?,
    })
}

pub(super) fn read_retry_throttling(
    value: &Value,
    path: &str,
    errors: &mut Errors,
) -> Option<RetryThrottling> {
    let throttling = json::object(value, path, errors)?;
    let max_tokens = json::required(throttling, "maxTokens", path, errors).and_then(|value| {
        let path = field(path, "maxTokens");
        let max = json::number(value, &path, errors)?;
        let milli = thousandths(max);
        if !(max > 0.0 && milli > 0 && milli <= 1_000_000) {
            errors.add(&path, "must be in the range (0, 1000]");
            return None;
        }
        Some(milli as u32)
    });
    let token_ratio = json::required(throttling, "tokenRatio", path, errors).and_then(|value| {
        let path = field(path, "tokenRatio");
        let ratio = json::number(value, &path, errors)?;
        let milli = thousandths(ratio);
        if ratio <= 0.0 || milli == 0 {
            errors.add(&path, "must be greater than 0");
            return None;
        }
        Some(u32::try_from(milli).unwrap_or(u32::MAX))
    });
    Some(RetryThrottling {
        max_milli_tokens: max_tokens?,
        milli_token_ratio: token_ratio?,
    })
}

/// `maxAttempts`: at least 2, and more than [`MAX_ATTEMPTS_LIMIT`] reads
/// as the limit.
fn read_max_attempts(policy: &Map<String, Value>, path: &str, errors: &mut Errors) -> Option<u32> {
    let value = json::required(policy, "maxAttempts", path, errors)?;
    let path = field(path, "maxAttempts");
    let attempts = json::integer(value, &path, errors)?;
    if attempts < 2 {
        errors.add(&path, "must be at least 2");
        return None;
    }
    Some(attempts.min(i64::from(MAX_ATTEMPTS_LIMIT)) as u32)
}

/// A list of status codes, each a case-insensitive name (`"UNAVAILABLE"`)
/// or a number (`14`).
fn read_codes(value: &Value, path: &str, errors: &mut Errors) -> Option<CodeSet> {
    let list = json::array(value, path, errors)?;
    let mut codes = CodeSet::default();
    for (i, code) in list.iter().enumerate() {
        let path = format!("{path}[{i}]");
        let parsed = match code {
            Value::String(name) => code_from_name(name),
            Value::Number(n) => n
                .as_u64()
                .filter(|&n| n <= 16)
                .map(|n| Code::from_i32(n as i32)),
            _ => {
                errors.add(&path, "is not a string or integer");
                continue;
            }
        };
        match parsed {
            Some(code) => codes.insert(code),
            None => errors.add(&path, "failed to parse status code"),
        }
    }
    Some(codes)
}

fn code_from_name(name: &str) -> Option<Code> {
    const NAMES: [&str; 17] = [
        "OK",
        "CANCELLED",
        "UNKNOWN",
        "INVALID_ARGUMENT",
        "DEADLINE_EXCEEDED",
        "NOT_FOUND",
        "ALREADY_EXISTS",
        "PERMISSION_DENIED",
        "RESOURCE_EXHAUSTED",
        "FAILED_PRECONDITION",
        "ABORTED",
        "OUT_OF_RANGE",
        "UNIMPLEMENTED",
        "INTERNAL",
        "UNAVAILABLE",
        "DATA_LOSS",
        "UNAUTHENTICATED",
    ];
    NAMES
        .iter()
        .position(|n| n.eq_ignore_ascii_case(name))
        .map(|i| Code::from_i32(i as i32))
}

#[cfg(test)]
mod built_in_code {
    use std::time::Duration;

    use super::*;
    use crate::client::service_config::ServiceConfig;

    #[test]
    fn retry_policy_built_in_code() {
        let ms = Duration::from_millis;
        let p = RetryPolicy::new(
            9,
            ms(100),
            ms(1000),
            2.0,
            [Code::Unavailable, Code::Aborted],
        )
        .unwrap();
        assert_eq!(p.max_attempts(), MAX_ATTEMPTS_LIMIT, "capped as from JSON");
        assert_eq!((p.initial_backoff(), p.max_backoff()), (ms(100), ms(1000)));
        assert_eq!(p.backoff_multiplier(), 2.0);
        assert!(p.is_retryable(Code::Aborted) && !p.is_retryable(Code::Internal));
        // The same policy as its JSON.
        let json = ServiceConfig::parse(
            r#"{"methodConfig": [{"name": [{}], "retryPolicy": {"maxAttempts": 9,
                "initialBackoff": "0.1s", "maxBackoff": "1s", "backoffMultiplier": 2,
                "retryableStatusCodes": ["UNAVAILABLE", "ABORTED"]}}]}"#,
        )
        .unwrap();
        assert_eq!(
            json.method_config("/a.B/C").unwrap().retry_policy(),
            Some(&p)
        );

        let bad = |r: Result<RetryPolicy, InvalidRetryPolicy>| r.unwrap_err();
        let codes = [Code::Unavailable];
        assert_eq!(
            bad(RetryPolicy::new(1, ms(1), ms(1), 2.0, codes)),
            InvalidRetryPolicy::TooFewAttempts(1)
        );
        assert_eq!(
            bad(RetryPolicy::new(2, ms(0), ms(1), 2.0, codes)),
            InvalidRetryPolicy::ZeroInitialBackoff
        );
        assert_eq!(
            bad(RetryPolicy::new(2, ms(1), ms(0), 2.0, codes)),
            InvalidRetryPolicy::ZeroMaxBackoff
        );
        assert!(matches!(
            bad(RetryPolicy::new(2, ms(1), ms(1), 0.0, codes)),
            InvalidRetryPolicy::BadMultiplier(_)
        ));
        assert!(matches!(
            bad(RetryPolicy::new(2, ms(1), ms(1), f64::NAN, codes)),
            InvalidRetryPolicy::BadMultiplier(_)
        ));
        assert_eq!(
            bad(RetryPolicy::new(2, ms(1), ms(1), 2.0, [])),
            InvalidRetryPolicy::NoRetryableCodes
        );
        assert!(
            InvalidRetryPolicy::NoRetryableCodes
                .to_string()
                .contains("retryable")
        );
    }
}
