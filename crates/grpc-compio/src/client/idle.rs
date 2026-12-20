//! Channel idleness: a channel with no calls for its idle timeout closes
//! its connections and goes idle, and its next call brings it back.
//!
//! [`IdleTimer`] is the sans-IO part. Calls count themselves in and out
//! through an [`Activity`] (two plain counters, written on the channel's
//! core); the channel's driver asks the timer what to do when its deadline
//! comes, and tells it when a call has woken the channel up.

use crate::util::later;
use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

/// gRPC's default idle timeout: 30 minutes.
pub(crate) const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// The calls on a channel, as they start and end.
#[derive(Debug, Default)]
pub(crate) struct Activity {
    /// Calls in progress.
    active: Cell<usize>,
    /// Calls ever started: if it moved, the channel wasn't idle.
    started: Cell<u64>,
    /// When the last call in progress ended, leaving none.
    quiet_since: Cell<Option<Instant>>,
}

impl Activity {
    pub(crate) fn new() -> Rc<Self> {
        Rc::default()
    }

    /// A call started; the returned guard counts it out when dropped.
    pub(crate) fn call_started(self: &Rc<Self>) -> ActiveCall {
        self.active.set(self.active.get() + 1);
        self.started.set(self.started.get().wrapping_add(1));
        ActiveCall(Rc::clone(self))
    }

    pub(crate) fn active(&self) -> usize {
        self.active.get()
    }

    fn started(&self) -> u64 {
        self.started.get()
    }

    /// The last call in progress ended at `now`.
    pub(crate) fn quiet_at(&self, now: Instant) {
        self.quiet_since.set(Some(now));
    }

    fn quiet_since(&self) -> Option<Instant> {
        self.quiet_since.get()
    }
}

/// One call in progress on a channel.
#[derive(Debug)]
pub(crate) struct ActiveCall(Rc<Activity>);

impl Drop for ActiveCall {
    fn drop(&mut self) {
        let active = &self.0.active;
        active.set(active.get().saturating_sub(1));
        if active.get() == 0 {
            self.0.quiet_at(crate::rt::now());
        }
    }
}

/// What the driver should do when the timer's deadline comes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdleAction {
    /// Nothing yet; look again at [`IdleTimer::poll_timeout`].
    Wait,
    /// No call for the whole timeout: close the connections and go idle.
    EnterIdle,
}

/// When a channel goes idle.
#[derive(Debug)]
pub(crate) struct IdleTimer {
    /// `None`: never.
    timeout: Option<Duration>,
    idle: bool,
    /// When the timer looks next.
    deadline: Option<Instant>,
    /// The call count when the timer last looked.
    seen_started: u64,
}

impl IdleTimer {
    /// A timer for a channel that has just become active at `now`; `None`
    /// (or zero) never goes idle.
    pub(crate) fn new(timeout: Option<Duration>, now: Instant) -> Self {
        let timeout = timeout.filter(|t| !t.is_zero());
        IdleTimer {
            timeout,
            idle: false,
            deadline: timeout.map(|t| later(now, t)),
            seen_started: 0,
        }
    }

    /// Whether the channel is idle.
    pub(crate) fn is_idle(&self) -> bool {
        self.idle
    }

    /// When [`on_timer`](Self::on_timer) should run next.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        if self.idle { None } else { self.deadline }
    }

    /// The deadline came: idle if no call is in progress, none started
    /// since the last look, and the last one ended a whole timeout ago.
    /// Otherwise the timer looks again a timeout after the last call ended,
    /// or, while one runs or one started since, a timeout after now.
    pub(crate) fn on_timer(&mut self, now: Instant, activity: &Activity) -> IdleAction {
        let Some(timeout) = self.timeout else {
            return IdleAction::Wait;
        };
        if self.idle || self.deadline.is_some_and(|at| at > now) {
            return IdleAction::Wait;
        }
        let started = activity.started();
        let moved = started != self.seen_started;
        self.seen_started = started;
        if activity.active() > 0 {
            self.deadline = Some(later(now, timeout));
            return IdleAction::Wait;
        }
        // Counted from when the last call ended, not from the look that
        // found it ended.
        if let Some(at) = activity.quiet_since().map(|since| later(since, timeout))
            && at > now
        {
            self.deadline = Some(at);
            return IdleAction::Wait;
        }
        if !moved {
            self.idle = true;
            self.deadline = None;
            return IdleAction::EnterIdle;
        }
        self.deadline = Some(later(now, timeout));
        IdleAction::Wait
    }

    /// A call woke the channel up: count the timeout from `now` again.
    pub(crate) fn on_exit_idle(&mut self, now: Instant, activity: &Activity) {
        self.idle = false;
        self.seen_started = activity.started();
        self.deadline = self.timeout.map(|t| later(now, t));
    }
}

#[cfg(test)]
mod tests {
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
}
