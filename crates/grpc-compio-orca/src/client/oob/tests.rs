use super::*;

const S: Duration = Duration::from_secs(1);

#[test]
fn opens_at_the_shortest_interval_and_stops_when_empty() {
    let now = Instant::now();
    let mut state = OobState::default();
    assert_eq!(state.next(now), Step::Stop);

    state.add(1, 10 * S);
    assert_eq!(state.next(now), Step::Open(10 * S));
    assert!(!state.should_close());

    // A shorter interval: close and reopen at it.
    state.add(2, 3 * S);
    assert!(state.should_close());
    state.on_closed();
    assert_eq!(state.next(now), Step::Open(3 * S));

    // A longer one changes nothing.
    state.add(3, 20 * S);
    assert!(!state.should_close());

    // The shortest goes: back to the next shortest.
    state.remove(2);
    assert!(state.should_close());
    state.on_closed();
    assert_eq!(state.next(now), Step::Open(10 * S));

    state.remove(1);
    state.remove(3);
    assert!(state.should_close());
    state.on_closed();
    assert_eq!(state.next(now), Step::Stop);
}

#[test]
fn failures_back_off_and_a_report_resets() {
    let start = Instant::now();
    let mut state = OobState::default();
    state.add(1, S);
    assert_eq!(state.next(start), Step::Open(S));

    // Jitter 0.5 is no jitter: 1s, 1.6s, 2.56s, ...
    state.on_ended(Code::Unavailable, false, start, 0.5);
    assert_eq!(state.next(start), Step::Wait(Some(start + S)));
    let t1 = start + S;
    assert_eq!(state.next(t1), Step::Open(S));
    state.on_ended(Code::Unavailable, false, t1, 0.5);
    assert_eq!(
        state.next(t1),
        Step::Wait(Some(t1 + Duration::from_millis(1600)))
    );
    let t2 = t1 + Duration::from_millis(1600);
    assert_eq!(state.next(t2), Step::Open(S));

    // It delivered, then ended: reopen straight away, backoff reset.
    state.on_report();
    state.on_ended(Code::Ok, true, t2, 0.5);
    assert_eq!(state.next(t2), Step::Open(S));
    state.on_ended(Code::Internal, false, t2, 0.5);
    assert_eq!(state.next(t2), Step::Wait(Some(t2 + S)));
}

#[test]
fn unimplemented_stops_asking() {
    let now = Instant::now();
    let mut state = OobState::default();
    state.add(1, S);
    assert_eq!(state.next(now), Step::Open(S));
    state.on_ended(Code::Unimplemented, false, now, 0.5);
    assert_eq!(state.next(now + 1000 * S), Step::Wait(None));
    state.add(2, S / 2);
    assert_eq!(state.next(now), Step::Wait(None));
    state.remove(1);
    state.remove(2);
    assert_eq!(state.next(now), Step::Stop);
}

#[test]
fn backoff_grows_to_its_cap_with_jitter() {
    assert_eq!(backoff(0, 0.5), S);
    assert_eq!(backoff(0, 0.0), Duration::from_millis(800));
    assert_eq!(backoff(1, 0.5), Duration::from_millis(1600));
    assert_eq!(backoff(30, 0.5), MAX_BACKOFF);
    assert!(backoff(u32::MAX, 0.999_999) <= MAX_BACKOFF.mul_f64(1.2));
}
