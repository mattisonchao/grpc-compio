use super::*;

#[test]
fn random_numbers_vary() {
    let draws: std::collections::HashSet<u64> = (0..1000).map(|_| random_u64()).collect();
    assert_eq!(draws.len(), 1000);
    // Both halves of the range show up.
    assert!(draws.iter().any(|&x| x >> 63 == 1));
    assert!(draws.iter().any(|&x| x >> 63 == 0));
}

#[test]
fn far_deadlines_arm_a_year_at_most_and_never_none() {
    let t0 = Instant::now();
    let year = crate::util::LONGEST_TIMER;
    let soon = t0 + Duration::from_secs(1);
    assert_eq!(arm(t0, soon), Arm::Until(soon));
    assert_eq!(arm(soon, t0), Arm::Until(t0), "a passed deadline");
    assert_eq!(arm(t0, t0 + year), Arm::Until(t0 + year));
    assert_eq!(arm(t0, t0 + 2 * year), Arm::Until(t0 + year));
    assert_eq!(arm(t0, t0 + NEVER), Arm::Never);
    assert_eq!(arm(t0, crate::util::later(t0, Duration::MAX)), Arm::Never);
}

// `Duration::MAX` once reached compio's timer, which macOS's kqueue
// rejects (EINVAL, a panic in compio): no timer is armed for "never",
// and none longer than a year.
#[test]
fn duration_max_sleeps_and_timeouts_never_come() {
    super::super::test(|| async {
        let short = Duration::from_millis(10);
        assert_eq!(timeout(Duration::MAX, async { 7 }).await, Ok(7));
        let never = crate::util::later(now(), Duration::MAX);
        assert_eq!(timeout_at(never, async { 8 }).await, Ok(8));
        assert_eq!(timeout(short, sleep(Duration::MAX)).await, Err(Elapsed));
        assert_eq!(timeout(short, sleep_until(never)).await, Err(Elapsed));
        // Far, but not never: armed a year at a time.
        let two_years = 2 * crate::util::LONGEST_TIMER;
        assert_eq!(timeout(two_years, async { 9 }).await, Ok(9));
        assert_eq!(timeout(short, sleep(two_years)).await, Err(Elapsed));
        assert_eq!(
            timeout(two_years, sleep(short)).await,
            Ok(()),
            "a near sleep inside a far timeout"
        );
    });
}

#[test]
fn yield_now_returns() {
    super::super::test(|| async {
        yield_now().await;
        let started = now();
        sleep(Duration::from_millis(5)).await;
        assert!(now() - started >= Duration::from_millis(5));
        assert_eq!(
            timeout(Duration::from_millis(1), sleep(Duration::from_secs(5))).await,
            Err(Elapsed)
        );
    });
}
