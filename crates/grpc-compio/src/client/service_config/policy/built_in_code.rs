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
    let json = r#"{"methodConfig": [{"name": [{}], "retryPolicy": {"maxAttempts": 9,
                "initialBackoff": "0.1s", "maxBackoff": "1s", "backoffMultiplier": 2,
                "retryableStatusCodes": ["UNAVAILABLE", "ABORTED"]}}]}"#
        .parse::<ServiceConfig>()
        .unwrap();
    assert_eq!(
        json.method_config("/a.B/C").unwrap().retry_policy(),
        Some(&p)
    );

    let bad = |r: Result<RetryPolicy, RetryPolicyError>| r.unwrap_err();
    let codes = [Code::Unavailable];
    assert_eq!(
        bad(RetryPolicy::new(1, ms(1), ms(1), 2.0, codes)),
        RetryPolicyError::TooFewAttempts(1)
    );
    assert_eq!(
        bad(RetryPolicy::new(2, ms(0), ms(1), 2.0, codes)),
        RetryPolicyError::ZeroInitialBackoff
    );
    assert_eq!(
        bad(RetryPolicy::new(2, ms(1), ms(0), 2.0, codes)),
        RetryPolicyError::ZeroMaxBackoff
    );
    assert!(matches!(
        bad(RetryPolicy::new(2, ms(1), ms(1), 0.0, codes)),
        RetryPolicyError::BadMultiplier(_)
    ));
    assert!(matches!(
        bad(RetryPolicy::new(2, ms(1), ms(1), f64::NAN, codes)),
        RetryPolicyError::BadMultiplier(_)
    ));
    assert_eq!(
        bad(RetryPolicy::new(2, ms(1), ms(1), 2.0, [])),
        RetryPolicyError::NoRetryableCodes
    );
    assert!(
        RetryPolicyError::NoRetryableCodes
            .to_string()
            .contains("retryable")
    );
}
