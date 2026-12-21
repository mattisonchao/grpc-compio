use std::time::{Duration, Instant};

use super::{NEVER, later, scale};

#[test]
fn adds_or_saturates_a_century_on() {
    let t0 = Instant::now();
    assert_eq!(
        later(t0, Duration::from_secs(1)),
        t0 + Duration::from_secs(1)
    );
    assert_eq!(later(t0, Duration::MAX), t0 + NEVER);
    assert_eq!(later(t0, Duration::from_secs(u64::MAX / 2)), t0 + NEVER);
}

#[test]
fn scales_or_saturates() {
    let s = Duration::from_secs(10);
    assert_eq!(scale(s, 1.5), Duration::from_secs(15));
    assert_eq!(scale(Duration::MAX, 1.1), Duration::MAX);
    assert_eq!(scale(Duration::MAX, 0.9), Duration::MAX.mul_f64(0.9));
    assert_eq!(scale(s, -1.0), Duration::ZERO);
    assert_eq!(scale(s, f64::NAN), Duration::ZERO);
}
