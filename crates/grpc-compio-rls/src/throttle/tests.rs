use super::*;

#[test]
fn throttles_when_accepts_lag() {
    let mut t = Throttle::default();
    let now = Instant::now();
    // With no answers, the probability climbs: (n - 0) / (n + 8).
    for _ in 0..8 {
        assert!(!t.throttle(now, 0.6));
    }
    // 8 requests, 0 accepts: p = 8 / 16 = 0.5.
    assert!(t.throttle(now, 0.49));
    // 9 requests now: p = 9 / 17.
    assert!(!t.throttle(now, 0.55));
}

#[test]
fn accepts_keep_it_open() {
    let mut t = Throttle::default();
    let now = Instant::now();
    for _ in 0..100 {
        assert!(!t.throttle(now, 0.0));
        t.accepted(now);
    }
}

#[test]
fn old_counts_leave_the_window() {
    let mut t = Throttle::default();
    let start = Instant::now();
    for i in 0..20 {
        t.throttle(start + Duration::from_millis(i * 100), 1.0);
    }
    assert!(t.throttle(start + Duration::from_secs(5), 0.5));
    // 30 s later the window is empty again.
    assert!(!t.throttle(start + Duration::from_secs(36), 0.0));
}
