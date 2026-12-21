use super::*;

const MIN: Duration = Duration::from_secs(60);

#[test]
fn a_duration_max_timeout_never_goes_idle() {
    let t0 = Instant::now();
    let activity = Activity::new();
    let mut timer = IdleTimer::new(Some(Duration::MAX), t0);
    let far = t0 + Duration::from_secs(50 * 365 * 24 * 3600);
    assert!(timer.poll_timeout().is_some_and(|at| at > far));
    assert_eq!(timer.on_timer(far, &activity), IdleAction::Wait);
    timer.on_exit_idle(far, &activity);
    assert!(timer.poll_timeout().is_some_and(|at| at > far));
}

#[test]
fn goes_idle_after_a_quiet_timeout() {
    let t0 = Instant::now();
    let activity = Activity::new();
    let mut timer = IdleTimer::new(Some(MIN), t0);
    assert_eq!(timer.poll_timeout(), Some(t0 + MIN));
    assert_eq!(timer.on_timer(t0 + MIN / 2, &activity), IdleAction::Wait);
    assert_eq!(timer.on_timer(t0 + MIN, &activity), IdleAction::EnterIdle);
    assert!(timer.is_idle());
    assert_eq!(timer.poll_timeout(), None);
    assert_eq!(timer.on_timer(t0 + 5 * MIN, &activity), IdleAction::Wait);

    // A call wakes it.
    let call = activity.call_started();
    let t1 = t0 + 10 * MIN;
    timer.on_exit_idle(t1, &activity);
    assert!(!timer.is_idle());
    assert_eq!(timer.poll_timeout(), Some(t1 + MIN));
    drop(call);
    // The call was counted before the wake-up: the next quiet
    // timeout idles it.
    assert_eq!(timer.on_timer(t1 + MIN, &activity), IdleAction::EnterIdle);
}

#[test]
fn a_running_call_keeps_it_awake() {
    let t0 = Instant::now();
    let activity = Activity::new();
    let mut timer = IdleTimer::new(Some(MIN), t0);
    let call = activity.call_started();
    assert_eq!(timer.on_timer(t0 + MIN, &activity), IdleAction::Wait);
    assert_eq!(timer.poll_timeout(), Some(t0 + 2 * MIN));
    // Still running a timeout later.
    assert_eq!(timer.on_timer(t0 + 2 * MIN, &activity), IdleAction::Wait);
    drop(call);
    assert_eq!(activity.active(), 0);
    // The countdown runs from the look after the end.
    assert_eq!(
        timer.on_timer(t0 + 3 * MIN, &activity),
        IdleAction::EnterIdle
    );
}

#[test]
fn a_short_call_in_between_restarts_the_countdown() {
    let t0 = Instant::now();
    let activity = Activity::new();
    let mut timer = IdleTimer::new(Some(MIN), t0);
    drop(activity.call_started());
    assert_eq!(timer.on_timer(t0 + MIN, &activity), IdleAction::Wait);
    assert_eq!(
        timer.on_timer(t0 + 2 * MIN, &activity),
        IdleAction::EnterIdle
    );
}

#[test]
fn the_countdown_runs_from_when_the_last_call_ended() {
    let t0 = Instant::now();
    let activity = Activity::new();
    let mut timer = IdleTimer::new(Some(MIN), t0);
    let call = activity.call_started();
    assert_eq!(timer.on_timer(t0 + MIN, &activity), IdleAction::Wait);
    drop(call);
    // The call ended a quarter timeout after that look: the next look,
    // a timeout after it, waits for the rest of the timeout.
    let ended = t0 + MIN + MIN / 4;
    activity.quiet_at(ended);
    assert_eq!(timer.on_timer(t0 + 2 * MIN, &activity), IdleAction::Wait);
    assert_eq!(timer.poll_timeout(), Some(ended + MIN));
    assert_eq!(
        timer.on_timer(ended + MIN, &activity),
        IdleAction::EnterIdle
    );
}

/// A call that started and ended a whole timeout ago, since the last
/// look, still counts as activity: the countdown starts again.
#[test]
fn a_call_since_the_last_look_restarts_the_countdown_even_long_done() {
    let t0 = Instant::now();
    let activity = Activity::new();
    let mut timer = IdleTimer::new(Some(MIN), t0);
    drop(activity.call_started());
    activity.quiet_at(t0);
    assert_eq!(timer.on_timer(t0 + MIN, &activity), IdleAction::Wait);
    assert_eq!(timer.poll_timeout(), Some(t0 + 2 * MIN));
    assert_eq!(
        timer.on_timer(t0 + 2 * MIN, &activity),
        IdleAction::EnterIdle
    );
}

#[test]
fn no_timeout_never_idles() {
    let t0 = Instant::now();
    let activity = Activity::new();
    for timeout in [None, Some(Duration::ZERO)] {
        let mut timer = IdleTimer::new(timeout, t0);
        assert_eq!(timer.poll_timeout(), None);
        assert_eq!(timer.on_timer(t0 + 100 * MIN, &activity), IdleAction::Wait);
    }
}
