use super::*;

const D: Duration = CONNECTION_ATTEMPT_DELAY;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[test]
fn the_next_attempt_starts_after_the_delay_without_stopping_the_first() {
    let t0 = Instant::now();
    let mut race = Race::new(3, D);
    assert_eq!(race.start(t0), Next::Attempt(0));
    assert_eq!(race.poll_timeout(), Some(t0 + D));
    assert_eq!(race.tick(t0 + ms(249)), Next::Wait);
    assert_eq!(race.tick(t0 + D), Next::Attempt(1));
    assert_eq!(race.poll_timeout(), Some(t0 + 2 * D));
    assert_eq!(race.tick(t0 + 2 * D), Next::Attempt(2));
    // The last address has no timer: it waits for the attempts to end.
    assert_eq!(race.poll_timeout(), None);
    assert_eq!(race.tick(t0 + ms(10_000)), Next::Wait);
    assert_eq!(race.failed(1, t0 + ms(600)), Next::Wait);
    assert_eq!(race.failed(0, t0 + ms(700)), Next::Wait);
    assert_eq!(race.failed(2, t0 + ms(800)), Next::AllFailed);
}

#[test]
fn a_failure_before_the_delay_starts_the_next_at_once() {
    let t0 = Instant::now();
    let mut race = Race::new(3, D);
    assert_eq!(race.start(t0), Next::Attempt(0));
    assert_eq!(race.failed(0, t0 + ms(10)), Next::Attempt(1));
    // A fresh delay from the new attempt.
    assert_eq!(race.poll_timeout(), Some(t0 + ms(10) + D));
    assert_eq!(race.tick(t0 + ms(10) + D), Next::Attempt(2));
    assert_eq!(race.poll_timeout(), None);
}

#[test]
fn an_earlier_failure_waits_for_the_timer() {
    let t0 = Instant::now();
    let mut race = Race::new(3, D);
    race.start(t0);
    assert_eq!(race.tick(t0 + D), Next::Attempt(1));
    // Attempt 1 is the latest and still runs: 0 failing changes nothing.
    assert_eq!(race.failed(0, t0 + ms(300)), Next::Wait);
    assert_eq!(race.poll_timeout(), Some(t0 + 2 * D));
    assert_eq!(race.failed(1, t0 + ms(400)), Next::Attempt(2));
}

#[test]
fn stray_and_repeated_reports_are_ignored() {
    let t0 = Instant::now();
    let mut race = Race::new(2, D);
    race.start(t0);
    assert_eq!(race.failed(1, t0), Next::Wait);
    assert_eq!(race.failed(7, t0), Next::Wait);
    assert_eq!(race.failed(0, t0), Next::Attempt(1));
    assert_eq!(race.failed(0, t0), Next::Wait);
    assert_eq!(race.failed(1, t0), Next::AllFailed);
}

#[test]
fn one_or_no_address() {
    let t0 = Instant::now();
    let mut race = Race::new(1, D);
    assert_eq!(race.start(t0), Next::Attempt(0));
    assert_eq!(race.poll_timeout(), None);
    assert_eq!(race.failed(0, t0), Next::AllFailed);
    assert_eq!(Race::new(0, D).start(t0), Next::AllFailed);
}

#[test]
fn interleaving_alternates_families_from_the_first() {
    let a = |s: &str| -> SocketAddr { s.parse().unwrap() };
    let list = vec![
        a("[::1]:1"),
        a("[::2]:1"),
        a("[::3]:1"),
        a("10.0.0.1:1"),
        a("10.0.0.2:1"),
    ];
    assert_eq!(
        interleave_by(list, Family::of),
        vec![
            a("[::1]:1"),
            a("10.0.0.1:1"),
            a("[::2]:1"),
            a("10.0.0.2:1"),
            a("[::3]:1"),
        ]
    );
    let v4 = vec![a("10.0.0.2:1"), a("10.0.0.1:1")];
    assert_eq!(interleave_by(v4.clone(), Family::of), v4);
    let mixed = vec![a("10.0.0.1:1"), a("10.0.0.2:1"), a("[::1]:1")];
    assert_eq!(
        interleave_by(mixed, Family::of),
        vec![a("10.0.0.1:1"), a("[::1]:1"), a("10.0.0.2:1")]
    );
    assert!(interleave_by(Vec::<u8>::new(), |_| 0).is_empty());
}

#[test]
fn interleaving_keeps_items_without_a_family_in_a_turn_of_their_own() {
    let items = vec![
        (1, None),
        (2, Some(Family::V6)),
        (3, None),
        (4, Some(Family::V4)),
    ];
    let order: Vec<i32> = interleave_by(items, |(_, f)| *f)
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(order, [1, 2, 4, 3]);
}
