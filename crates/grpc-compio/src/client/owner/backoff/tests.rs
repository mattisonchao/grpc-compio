use super::*;

fn no_jitter() -> BackoffConfig {
    BackoffConfig {
        jitter: 0.0,
        ..BackoffConfig::default()
    }
}

#[test]
fn grows_by_the_multiplier_up_to_the_max() {
    let mut b = Backoff::new(no_jitter(), 7);
    let secs: Vec<f64> = (0..13).map(|_| b.next_delay().as_secs_f64()).collect();
    let mut want = 1.0f64;
    for got in &secs {
        assert!((got - want).abs() < 1e-6, "{secs:?}");
        want = (want * 1.6).min(120.0);
    }
    assert_eq!(secs[12], 120.0);
}

#[test]
fn duration_max_saturates() {
    for initial in [Duration::from_secs(1), Duration::MAX] {
        let mut b = Backoff::new(
            BackoffConfig {
                initial,
                max: Duration::MAX,
                ..BackoffConfig::default()
            },
            7,
        );
        for _ in 0..200 {
            b.next_delay();
        }
        assert!(b.next_delay() > Duration::from_secs(u64::MAX / 2));
    }
}

#[test]
fn reset_starts_over() {
    let mut b = Backoff::new(no_jitter(), 7);
    b.next_delay();
    b.next_delay();
    b.reset();
    assert_eq!(b.next_delay(), Duration::from_secs(1));
}

#[test]
fn jitter_stays_within_twenty_percent_and_varies() {
    let mut seen = std::collections::HashSet::new();
    for seed in 0..200 {
        let mut b = Backoff::new(BackoffConfig::default(), seed);
        let d = b.next_delay();
        assert!(d >= Duration::from_millis(800) && d <= Duration::from_millis(1200));
        seen.insert(d);
    }
    assert!(seen.len() > 100, "jitter barely varies: {}", seen.len());
}

#[test]
fn same_seed_same_delays() {
    let mut a = Backoff::new(BackoffConfig::default(), 42);
    let mut b = Backoff::new(BackoffConfig::default(), 42);
    for _ in 0..10 {
        assert_eq!(a.next_delay(), b.next_delay());
    }
}
