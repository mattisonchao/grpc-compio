use std::time::{Duration, Instant};

use super::*;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

struct Harness {
    state: SlotState,
    t0: Instant,
    now: Instant,
}

impl Harness {
    fn new() -> Self {
        let t0 = Instant::now();
        Harness {
            state: SlotState::new(),
            t0,
            now: t0,
        }
    }

    fn event(&mut self, event: Event) -> Vec<Action> {
        let mut out = Vec::new();
        self.state.handle(event, self.now, &mut out);
        out
    }

    fn tick(&mut self, offset: Duration) -> Vec<Action> {
        self.now = self.t0 + offset;
        self.event(Event::Timer)
    }

    fn accept(&mut self) -> ConnId {
        match self.event(Event::Accepted)[..] {
            [Action::Spawn(id)] => id,
            ref other => panic!("accepted, got {other:?}"),
        }
    }

    fn timeout(&self) -> Option<Duration> {
        self.state.poll_timeout().map(|t| t - self.t0)
    }
}

#[test]
fn accepts_and_registers_connections() {
    let mut h = Harness::new();
    assert!(h.state.wants_accept());
    let a = h.accept();
    let b = h.accept();
    assert_ne!(a, b);
    assert_eq!(h.state.connections(), 2);
    assert_eq!(h.event(Event::ConnectionEnded(a)), []);
    assert_eq!(h.state.connections(), 1);
    assert_eq!(h.state.phase(), Phase::Accepting);
    assert_eq!(h.timeout(), None);
}

#[test]
fn ids_are_never_reused() {
    let mut h = Harness::new();
    let mut seen = HashSet::new();
    for _ in 0..1000 {
        let id = h.accept();
        assert!(seen.insert(id));
        h.event(Event::ConnectionEnded(id));
    }
}

#[test]
fn temporary_accept_failures_back_off_and_double() {
    let mut h = Harness::new();
    let mut expected = ms(5);
    let mut at = Duration::ZERO;
    for _ in 0..12 {
        assert_eq!(h.event(Event::AcceptFailed { temporary: true }), []);
        assert!(!h.state.wants_accept());
        assert_eq!(h.timeout(), Some(at + expected));
        // Not before the delay.
        assert_eq!(h.tick(at + expected - ms(1)), []);
        assert!(!h.state.wants_accept());
        at += expected;
        assert_eq!(h.tick(at), []);
        assert!(h.state.wants_accept());
        assert_eq!(h.timeout(), None);
        expected = (expected * 2).min(MAX_ACCEPT_DELAY);
    }
    // Capped at one second.
    assert_eq!(expected, MAX_ACCEPT_DELAY);
}

#[test]
fn a_successful_accept_resets_the_backoff() {
    let mut h = Harness::new();
    h.event(Event::AcceptFailed { temporary: true });
    h.tick(ms(5));
    h.event(Event::AcceptFailed { temporary: true });
    assert_eq!(h.timeout(), Some(ms(15)));
    h.tick(ms(15));
    h.accept();
    h.event(Event::AcceptFailed { temporary: true });
    assert_eq!(h.timeout(), Some(ms(20)));
}

#[test]
fn a_permanent_accept_failure_drains_and_fails() {
    let mut h = Harness::new();
    let a = h.accept();
    assert_eq!(
        h.event(Event::AcceptFailed { temporary: false }),
        [Action::GoAwayAll]
    );
    assert!(h.state.failed());
    assert!(!h.state.wants_accept());
    assert_eq!(h.state.phase(), Phase::Draining);
    assert_eq!(h.event(Event::ConnectionEnded(a)), [Action::Finish]);
    assert_eq!(h.state.phase(), Phase::Done);
}

#[test]
fn shutdown_without_connections_finishes_at_once() {
    let mut h = Harness::new();
    assert_eq!(
        h.event(Event::ShutdownRequested),
        [Action::GoAwayAll, Action::Finish]
    );
    assert_eq!(h.state.phase(), Phase::Done);
    assert!(!h.state.failed());
}

#[test]
fn shutdown_waits_for_every_connection() {
    let mut h = Harness::new();
    let ids: Vec<_> = (0..3).map(|_| h.accept()).collect();
    assert_eq!(h.event(Event::ShutdownRequested), [Action::GoAwayAll]);
    assert_eq!(h.event(Event::ShutdownRequested), []);
    assert_eq!(h.event(Event::ConnectionEnded(ids[1])), []);
    assert_eq!(h.event(Event::ConnectionEnded(ids[0])), []);
    assert_eq!(h.state.phase(), Phase::Draining);
    assert_eq!(h.event(Event::ConnectionEnded(ids[2])), [Action::Finish]);
    assert_eq!(h.state.phase(), Phase::Done);
}

#[test]
fn shutdown_cancels_a_backoff() {
    let mut h = Harness::new();
    h.event(Event::AcceptFailed { temporary: true });
    assert!(h.timeout().is_some());
    h.event(Event::ShutdownRequested);
    assert_eq!(h.timeout(), None);
    assert!(!h.state.wants_accept());
}

#[test]
fn accepts_after_shutdown_are_rejected() {
    let mut h = Harness::new();
    let a = h.accept();
    h.event(Event::ShutdownRequested);
    assert_eq!(h.event(Event::Accepted), [Action::Reject]);
    assert_eq!(h.state.connections(), 1);
    assert_eq!(h.event(Event::AcceptFailed { temporary: false }), []);
    assert!(!h.state.failed());
    assert_eq!(h.event(Event::ConnectionEnded(a)), [Action::Finish]);
}

#[test]
fn handed_calls_are_taken_until_done() {
    let mut h = Harness::new();
    assert_eq!(h.event(Event::Handed), [Action::StartHanded]);
    let a = h.accept();
    h.event(Event::ShutdownRequested);
    assert_eq!(h.event(Event::Handed), [Action::StartHanded]);
    // Two handed calls still run: the server isn't done.
    assert_eq!(h.event(Event::ConnectionEnded(a)), []);
    assert_eq!(h.event(Event::HandedEnded), []);
    assert_eq!(h.event(Event::HandedEnded), [Action::Finish]);
    assert_eq!(h.event(Event::Handed), [Action::RefuseHanded]);
}

/// A slot with no connections of its own, running only calls other slots
/// (or a bridge) handed it, drains them too: its grace cancels them, and it
/// is done once they end.
#[test]
fn a_grace_cancels_the_handed_calls_too() {
    let mut h = Harness::new();
    assert_eq!(h.event(Event::Handed), [Action::StartHanded]);
    assert_eq!(h.event(Event::ShutdownRequested), [Action::GoAwayAll]);
    h.event(Event::ShutdownGrace(Duration::from_millis(100)));
    h.now += Duration::from_millis(100);
    assert_eq!(h.event(Event::Timer), [Action::CancelCalls]);
    assert_eq!(h.event(Event::HandedEnded), [Action::Finish]);
}

/// A shielded handler that outlived its connection keeps a draining slot
/// until it ends; the grace still cancels it.
#[test]
fn a_draining_slot_waits_for_shielded_handlers() {
    let mut h = Harness::new();
    let a = h.accept();
    assert_eq!(h.event(Event::Shielded(true)), []);
    assert_eq!(h.event(Event::ShutdownRequested), [Action::GoAwayAll]);
    h.event(Event::ShutdownGrace(ms(100)));
    assert_eq!(h.event(Event::ConnectionEnded(a)), []);
    assert_eq!(h.state.phase(), Phase::Draining);
    assert_eq!(h.tick(ms(100)), [Action::CancelCalls]);
    assert_eq!(h.event(Event::Shielded(false)), [Action::Finish]);
}

/// While accepting, shielded handlers come and go without ending anything;
/// an exhausted slot waits for them as for its connections.
#[test]
fn an_exhausted_slot_waits_for_shielded_handlers() {
    let mut h = Harness::new();
    assert_eq!(h.event(Event::Shielded(true)), []);
    assert_eq!(h.event(Event::Shielded(false)), []);
    assert_eq!(h.state.phase(), Phase::Accepting);
    assert_eq!(h.event(Event::Shielded(true)), []);
    assert_eq!(h.event(Event::IncomingEnded), []);
    assert_eq!(h.event(Event::Shielded(false)), [Action::Finish]);
}

#[test]
fn connections_past_the_limit_are_refused_until_one_ends() {
    let mut h = Harness::new();
    h.state = SlotState::new().with_max_connections(Some(2));
    let a = h.accept();
    let _b = h.accept();
    assert_eq!(h.event(Event::Accepted), [Action::Refuse]);
    assert_eq!(h.event(Event::Accepted), [Action::Refuse]);
    assert_eq!(h.state.connections(), 2);
    // Refusing is no accept failure: accepting goes on, without a pause.
    assert!(h.state.wants_accept());
    assert_eq!(h.timeout(), None);
    h.event(Event::ConnectionEnded(a));
    let c = h.accept();
    assert_ne!(c, a, "a freed entry takes a new id");
    assert_eq!(h.event(Event::Accepted), [Action::Refuse]);
    // Shutting down rejects rather than refuses.
    h.event(Event::ShutdownRequested);
    assert_eq!(h.event(Event::Accepted), [Action::Reject]);
}

#[test]
fn a_limit_of_zero_refuses_every_connection() {
    let mut h = Harness::new();
    h.state = SlotState::new().with_max_connections(Some(0));
    assert_eq!(h.event(Event::Accepted), [Action::Refuse]);
    assert_eq!(h.state.connections(), 0);
    // Handed calls still run: they come over the inbox, not the listener.
    assert_eq!(h.event(Event::Handed), [Action::StartHanded]);
}

#[test]
fn connections_ending_while_accepting_do_not_finish() {
    let mut h = Harness::new();
    let a = h.accept();
    assert_eq!(h.event(Event::ConnectionEnded(a)), []);
    assert_eq!(h.state.phase(), Phase::Accepting);
    assert!(h.state.wants_accept());
}

#[test]
fn an_ended_incoming_serves_its_connections_until_they_end() {
    let mut h = Harness::new();
    let a = h.accept();
    let b = h.accept();
    assert_eq!(h.event(Event::IncomingEnded), []);
    assert_eq!(h.state.phase(), Phase::Exhausted);
    assert!(!h.state.wants_accept());
    assert_eq!(h.timeout(), None);
    assert_eq!(h.event(Event::ConnectionEnded(a)), []);
    assert_eq!(h.event(Event::Handed), [Action::StartHanded]);
    assert_eq!(h.event(Event::ConnectionEnded(b)), []);
    assert_eq!(h.event(Event::HandedEnded), [Action::Finish]);
    assert_eq!(h.state.phase(), Phase::Done);
    assert!(!h.state.failed());
}

#[test]
fn an_ended_incoming_without_connections_finishes_at_once() {
    let mut h = Harness::new();
    assert_eq!(h.event(Event::IncomingEnded), [Action::Finish]);
    assert_eq!(h.state.phase(), Phase::Done);
}

#[test]
fn a_shutdown_after_the_incoming_ended_drains() {
    let mut h = Harness::new();
    let a = h.accept();
    h.event(Event::IncomingEnded);
    assert_eq!(h.event(Event::ShutdownRequested), [Action::GoAwayAll]);
    assert_eq!(h.state.phase(), Phase::Draining);
    assert_eq!(h.event(Event::ConnectionEnded(a)), [Action::Finish]);
}

#[test]
fn an_incoming_that_ends_while_paused_stops_the_backoff() {
    let mut h = Harness::new();
    let a = h.accept();
    h.event(Event::AcceptFailed { temporary: true });
    assert_eq!(h.timeout(), Some(ms(5)));
    h.event(Event::IncomingEnded);
    assert_eq!(h.timeout(), None);
    // Ending again, or once draining, changes nothing.
    assert_eq!(h.event(Event::IncomingEnded), []);
    assert_eq!(h.event(Event::ShutdownRequested), [Action::GoAwayAll]);
    assert_eq!(h.event(Event::IncomingEnded), []);
    assert_eq!(h.event(Event::ConnectionEnded(a)), [Action::Finish]);
}

#[test]
fn a_shutdown_grace_cancels_the_calls_once_it_passes() {
    let mut h = Harness::new();
    let a = h.accept();
    assert_eq!(h.event(Event::ShutdownRequested), [Action::GoAwayAll]);
    assert_eq!(h.event(Event::ShutdownGrace(ms(100))), []);
    assert_eq!(h.timeout(), Some(ms(100)));
    // A later, longer grace doesn't put it off; a shorter one brings it in.
    h.event(Event::ShutdownGrace(ms(200)));
    assert_eq!(h.timeout(), Some(ms(100)));
    h.event(Event::ShutdownGrace(ms(50)));
    assert_eq!(h.timeout(), Some(ms(50)));
    assert_eq!(h.tick(ms(49)), []);
    assert_eq!(h.tick(ms(50)), [Action::CancelCalls]);
    // Once only.
    assert_eq!(h.timeout(), None);
    assert_eq!(h.tick(ms(60)), []);
    assert_eq!(h.event(Event::ConnectionEnded(a)), [Action::Finish]);
}

#[test]
fn a_shutdown_grace_needs_a_draining_slot() {
    let mut h = Harness::new();
    // Before the shutdown: ignored.
    assert_eq!(h.event(Event::ShutdownGrace(ms(10))), []);
    assert_eq!(h.timeout(), None);
    // A slot that finishes before the grace passes cancels nothing.
    let a = h.accept();
    h.event(Event::ShutdownRequested);
    h.event(Event::ShutdownGrace(ms(100)));
    assert_eq!(h.event(Event::ConnectionEnded(a)), [Action::Finish]);
    assert_eq!(h.timeout(), None);
    assert_eq!(h.tick(ms(200)), []);
    assert_eq!(h.event(Event::ShutdownGrace(ms(10))), []);
}
/// A default slot state accepts, with no connection limit.
#[test]
fn the_default_state_accepts() {
    let state = SlotState::default();
    assert_eq!(state.phase(), Phase::Accepting);
    assert!(state.wants_accept());
    assert_eq!(state.max_connections, None);
}
