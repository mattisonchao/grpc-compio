use std::time::{Duration, Instant};

use super::*;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn limits() -> Limits {
    Limits {
        handshake_timeout: secs(120),
        keepalive: None,
        max_idle: None,
        max_age: None,
        age_grace: None,
        ping_policy: None,
    }
}

/// A connection under test, with a fake clock that starts at `t0`.
struct Harness {
    state: ConnState,
    t0: Instant,
    now: Instant,
    out: Vec<Action>,
}

impl Harness {
    fn new(limits: Limits) -> Self {
        let t0 = Instant::now();
        Harness {
            state: ConnState::new(limits, t0),
            t0,
            now: t0,
            out: Vec::new(),
        }
    }

    /// Handshaken at `t0`.
    fn serving(limits: Limits) -> Self {
        let mut h = Harness::new(limits);
        assert_eq!(h.event(Event::Handshaken), []);
        h
    }

    fn at(&self, offset: Duration) -> Instant {
        self.t0 + offset
    }

    fn event(&mut self, event: Event) -> Vec<Action> {
        self.out.clear();
        self.state.handle(event, self.now, &mut self.out);
        self.out.clone()
    }

    /// Moves the clock to `t0 + offset` and fires the timer there.
    fn tick(&mut self, offset: Duration) -> Vec<Action> {
        let now = self.at(offset);
        assert!(now >= self.now, "time goes forward");
        self.now = now;
        self.event(Event::Timer)
    }

    /// Moves the clock to `t0 + offset` without any event.
    fn advance(&mut self, offset: Duration) {
        self.now = self.at(offset);
    }

    /// Runs the timer every time `poll_timeout` says to, until `until`;
    /// returns every action with the time it came at.
    fn run_until(&mut self, until: Duration) -> Vec<(Duration, Action)> {
        let mut seen = Vec::new();
        while let Some(deadline) = self.state.poll_timeout() {
            if deadline > self.at(until) {
                break;
            }
            let offset = deadline.max(self.now) - self.t0;
            for action in self.tick(offset) {
                seen.push((offset, action));
            }
        }
        self.advance(until.max(self.now - self.t0));
        seen
    }

    fn timeout(&self) -> Option<Duration> {
        self.state.poll_timeout().map(|t| t - self.t0)
    }
}

// Handshake.

#[test]
fn handshake_must_finish_in_time() {
    let mut h = Harness::new(limits());
    assert_eq!(h.state.phase(), Phase::Handshaking);
    assert_eq!(h.timeout(), Some(secs(120)));
    assert_eq!(h.tick(secs(119)), []);
    assert_eq!(
        h.tick(secs(120)),
        [Action::Close(CloseReason::HandshakeTimeout)]
    );
    assert_eq!(h.state.phase(), Phase::Closed);
    assert_eq!(h.timeout(), None);
}

#[test]
fn handshake_in_time_starts_serving() {
    let mut h = Harness::new(limits());
    h.advance(secs(119));
    assert_eq!(h.event(Event::Handshaken), []);
    assert_eq!(h.state.phase(), Phase::Serving);
    // Nothing configured: nothing is ever due.
    assert_eq!(h.timeout(), None);
    assert_eq!(h.tick(secs(10_000)), []);
}

#[test]
fn shutdown_before_handshake_closes() {
    let mut h = Harness::new(limits());
    assert_eq!(
        h.event(Event::ShutdownRequested(None)),
        [Action::Close(CloseReason::ShutdownBeforeHandshake)]
    );
    assert_eq!(h.state.phase(), Phase::Closed);
}

#[test]
fn second_handshake_event_is_ignored() {
    let mut h = Harness::serving(Limits {
        max_age: Some(secs(10)),
        ..limits()
    });
    h.advance(secs(5));
    assert_eq!(h.event(Event::Handshaken), []);
    // The age still counts from the first.
    assert_eq!(h.timeout(), Some(secs(10)));
}

// Keep-alive.

fn keepalive(interval: u64, timeout: u64) -> Limits {
    Limits {
        keepalive: Some(KeepAlive {
            interval: secs(interval),
            timeout: secs(timeout),
        }),
        ..limits()
    }
}

#[test]
fn keepalive_pings_a_quiet_client() {
    let mut h = Harness::serving(keepalive(10, 3));
    assert_eq!(h.timeout(), Some(secs(10)));
    assert_eq!(h.tick(secs(9)), []);
    assert_eq!(h.tick(secs(10)), [Action::SendPing]);
    // Waiting for the answer.
    assert_eq!(h.timeout(), Some(secs(13)));
}

#[test]
fn keepalive_does_not_ping_while_reading() {
    let mut h = Harness::serving(keepalive(10, 3));
    for t in 1..=30 {
        h.advance(secs(t));
        assert_eq!(h.event(Event::Read(h.at(secs(t)))), []);
    }
    assert_eq!(h.timeout(), Some(secs(40)));
    assert_eq!(h.tick(secs(40)), [Action::SendPing]);
}

#[test]
fn keepalive_answered_ping_waits_another_interval() {
    let mut h = Harness::serving(keepalive(10, 3));
    assert_eq!(h.tick(secs(10)), [Action::SendPing]);
    h.advance(secs(11));
    assert_eq!(h.event(Event::PongReceived), []);
    assert_eq!(h.timeout(), Some(secs(21)));
    assert_eq!(h.tick(secs(21)), [Action::SendPing]);
}

#[test]
fn keepalive_unanswered_ping_closes() {
    let mut h = Harness::serving(keepalive(10, 3));
    assert_eq!(h.tick(secs(10)), [Action::SendPing]);
    assert_eq!(h.tick(ms(12_999)), []);
    assert_eq!(
        h.tick(secs(13)),
        [Action::Close(CloseReason::KeepAliveTimeout)]
    );
    assert_eq!(h.state.phase(), Phase::Closed);
    assert_eq!(h.timeout(), None);
}

#[test]
fn keepalive_reads_after_ping_extend_the_wait() {
    let mut h = Harness::serving(keepalive(10, 3));
    assert_eq!(h.tick(secs(10)), [Action::SendPing]);
    h.advance(secs(12));
    assert_eq!(h.event(Event::Read(h.at(secs(12)))), []);
    assert_eq!(h.timeout(), Some(secs(15)));
    assert_eq!(h.tick(secs(14)), []);
    assert_eq!(
        h.tick(secs(15)),
        [Action::Close(CloseReason::KeepAliveTimeout)]
    );
}

#[test]
fn keepalive_late_reported_read_counts_at_its_time() {
    let mut h = Harness::serving(keepalive(10, 3));
    // The driver learns at 9 s of a read at 4 s.
    h.advance(secs(9));
    assert_eq!(h.event(Event::Read(h.at(secs(4)))), []);
    assert_eq!(h.timeout(), Some(secs(14)));
    // A stale read report never moves the clock back.
    assert_eq!(h.event(Event::Read(h.at(secs(1)))), []);
    assert_eq!(h.timeout(), Some(secs(14)));
}

#[test]
fn keepalive_read_reported_at_timer_time_prevents_ping() {
    let mut h = Harness::serving(keepalive(10, 3));
    // The timer fires at 10 s, but the driver reports a read at 8 s first.
    h.advance(secs(10));
    assert_eq!(h.event(Event::Read(h.at(secs(8)))), []);
    assert_eq!(h.event(Event::Timer), []);
    assert_eq!(h.timeout(), Some(secs(18)));
}

#[test]
fn keepalive_stops_when_the_ping_is_refused() {
    let mut h = Harness::serving(keepalive(10, 3));
    assert_eq!(h.tick(secs(10)), [Action::SendPing]);
    assert_eq!(h.event(Event::PingRefused), []);
    assert_eq!(h.timeout(), None);
    assert_eq!(h.tick(secs(100)), []);
    assert_eq!(h.state.phase(), Phase::Serving);
}

#[test]
fn keepalive_pings_go_on_while_draining() {
    let mut h = Harness::serving(keepalive(10, 3));
    assert_eq!(h.event(Event::CallOpened), []);
    assert_eq!(
        h.event(Event::ShutdownRequested(None)),
        [Action::GoAway(DrainReason::Shutdown)]
    );
    assert_eq!(h.tick(secs(1)), [Action::CloseWhenIdle]);
    assert_eq!(h.tick(secs(10)), [Action::SendPing]);
    assert_eq!(
        h.tick(secs(13)),
        [Action::Close(CloseReason::KeepAliveTimeout)]
    );
}

#[test]
fn keepalive_ping_cycle_over_a_long_run() {
    let mut h = Harness::serving(keepalive(10, 3));
    let mut pings = 0;
    for round in 0..100u64 {
        let ping_at = secs(10 + round * 11);
        assert_eq!(h.run_until(ping_at), [(ping_at, Action::SendPing)]);
        pings += 1;
        h.advance(ping_at + secs(1));
        assert_eq!(h.event(Event::PongReceived), []);
    }
    assert_eq!(pings, 100);
    assert_eq!(h.state.phase(), Phase::Serving);
}

// Idle.

fn idle(n: u64) -> Limits {
    Limits {
        max_idle: Some(secs(n)),
        ..limits()
    }
}

#[test]
fn idle_connection_drains() {
    let mut h = Harness::serving(idle(30));
    assert_eq!(h.timeout(), Some(secs(30)));
    assert_eq!(h.tick(secs(29)), []);
    assert_eq!(h.tick(secs(30)), [Action::GoAway(DrainReason::Idle)]);
    assert_eq!(h.state.phase(), Phase::Draining);
    assert_eq!(h.state.drain_reason(), Some(DrainReason::Idle));
    // Unacknowledged, the GOAWAY stops waiting for the client.
    assert_eq!(h.timeout(), Some(secs(31)));
    assert_eq!(h.tick(secs(31)), [Action::CloseWhenIdle]);
    // Drains once.
    assert_eq!(h.timeout(), None);
    assert_eq!(h.tick(secs(1000)), []);
}

#[test]
fn idle_counts_from_the_last_call_end() {
    let mut h = Harness::serving(idle(30));
    h.advance(secs(5));
    assert_eq!(h.event(Event::CallOpened), []);
    // A connection with open calls is never idle.
    assert_eq!(h.timeout(), None);
    assert_eq!(h.tick(secs(100)), []);
    assert_eq!(h.event(Event::CallEnded), []);
    assert_eq!(h.timeout(), Some(secs(130)));
    assert_eq!(h.tick(secs(129)), []);
    assert_eq!(h.tick(secs(130)), [Action::GoAway(DrainReason::Idle)]);
}

#[test]
fn idle_needs_every_call_to_end() {
    let mut h = Harness::serving(idle(30));
    h.event(Event::CallOpened);
    h.event(Event::CallOpened);
    assert_eq!(h.state.open_calls(), 2);
    h.advance(secs(40));
    assert_eq!(h.event(Event::CallEnded), []);
    assert_eq!(h.timeout(), None);
    h.advance(secs(50));
    assert_eq!(h.event(Event::CallEnded), []);
    assert_eq!(h.state.open_calls(), 0);
    assert_eq!(h.timeout(), Some(secs(80)));
}

#[test]
fn idle_does_not_count_while_handshaking() {
    let mut h = Harness::new(idle(30));
    h.advance(secs(50));
    assert_eq!(h.event(Event::Handshaken), []);
    assert_eq!(h.timeout(), Some(secs(80)));
}

#[test]
fn reads_do_not_keep_an_idle_connection_open() {
    let mut h = Harness::serving(Limits {
        max_idle: Some(secs(30)),
        ..keepalive(10, 3)
    });
    let mut seen = Vec::new();
    for t in 1..=40 {
        h.advance(secs(t));
        seen.extend(h.event(Event::Read(h.at(secs(t)))));
    }
    assert_eq!(
        seen,
        [Action::GoAway(DrainReason::Idle), Action::CloseWhenIdle]
    );
}

// Age and grace.

fn age(age: u64, grace: Option<u64>) -> Limits {
    Limits {
        max_age: Some(secs(age)),
        age_grace: grace.map(secs),
        ..limits()
    }
}

#[test]
fn old_connection_drains_and_waits_for_its_calls() {
    let mut h = Harness::serving(age(60, None));
    h.event(Event::CallOpened);
    assert_eq!(h.timeout(), Some(secs(60)));
    assert_eq!(h.tick(secs(60)), [Action::GoAway(DrainReason::Age)]);
    // Unacknowledged, the GOAWAY stops waiting for the client.
    assert_eq!(h.timeout(), Some(secs(61)));
    assert_eq!(h.tick(secs(61)), [Action::CloseWhenIdle]);
    // Without a grace, the calls take as long as they need.
    assert_eq!(h.timeout(), None);
    assert_eq!(h.tick(secs(100_000)), []);
    assert_eq!(h.state.phase(), Phase::Draining);
}

#[test]
fn age_grace_closes_after_the_drain() {
    let mut h = Harness::serving(age(60, Some(5)));
    h.event(Event::CallOpened);
    assert_eq!(
        h.run_until(secs(100)),
        [
            (secs(60), Action::GoAway(DrainReason::Age)),
            (secs(61), Action::CloseWhenIdle),
            (secs(65), Action::Close(CloseReason::AgeGraceExpired)),
        ]
    );
    assert_eq!(h.state.phase(), Phase::Closed);
}

#[test]
fn age_grace_of_zero_closes_on_the_next_wakeup() {
    let mut h = Harness::serving(age(60, Some(0)));
    assert_eq!(
        h.run_until(secs(100)),
        [
            (secs(60), Action::GoAway(DrainReason::Age)),
            (secs(60), Action::Close(CloseReason::AgeGraceExpired)),
        ]
    );
}

#[test]
fn age_counts_from_the_handshake() {
    let mut h = Harness::new(age(60, None));
    h.advance(secs(7));
    h.event(Event::Handshaken);
    assert_eq!(h.timeout(), Some(secs(67)));
}

#[test]
fn age_grace_applies_when_already_draining() {
    let mut h = Harness::serving(age(60, Some(5)));
    h.event(Event::CallOpened);
    h.advance(secs(10));
    assert_eq!(
        h.event(Event::ShutdownRequested(None)),
        [Action::GoAway(DrainReason::Shutdown)]
    );
    // The age passes during the drain: no second GOAWAY, but the grace
    // still bounds the calls.
    assert_eq!(h.tick(secs(11)), [Action::CloseWhenIdle]);
    assert_eq!(h.tick(secs(60)), []);
    assert_eq!(
        h.tick(secs(65)),
        [Action::Close(CloseReason::AgeGraceExpired)]
    );
    assert_eq!(h.state.drain_reason(), Some(DrainReason::Shutdown));
}

#[test]
fn age_and_idle_due_together_drain_once() {
    let mut h = Harness::serving(Limits {
        max_idle: Some(secs(60)),
        ..age(60, None)
    });
    assert_eq!(h.tick(secs(60)), [Action::GoAway(DrainReason::Age)]);
    assert_eq!(h.timeout(), Some(secs(61)));
}

#[test]
fn idle_drain_is_still_bounded_by_the_age_grace() {
    let mut h = Harness::serving(Limits {
        max_idle: Some(secs(10)),
        ..age(60, Some(5))
    });
    assert_eq!(
        h.run_until(secs(100)),
        [
            (secs(10), Action::GoAway(DrainReason::Idle)),
            (secs(11), Action::CloseWhenIdle),
            // HTTP/2 has not finished the drain by the age: the grace
            // still closes it.
            (secs(65), Action::Close(CloseReason::AgeGraceExpired)),
        ]
    );
}

// Shutdown and the end.

#[test]
fn shutdown_drains_once() {
    let mut h = Harness::serving(limits());
    assert_eq!(
        h.event(Event::ShutdownRequested(None)),
        [Action::GoAway(DrainReason::Shutdown)]
    );
    assert_eq!(h.event(Event::ShutdownRequested(None)), []);
    assert_eq!(h.state.phase(), Phase::Draining);
}

#[test]
fn shutdown_keeps_counting_calls() {
    let mut h = Harness::serving(limits());
    h.event(Event::CallOpened);
    h.event(Event::ShutdownRequested(None));
    h.event(Event::CallEnded);
    assert_eq!(h.state.open_calls(), 0);
    assert_eq!(h.state.phase(), Phase::Draining);
}

#[test]
fn ended_connection_ignores_everything() {
    let mut h = Harness::serving(Limits {
        max_idle: Some(secs(1)),
        ..keepalive(1, 1)
    });
    assert_eq!(h.event(Event::Ended), []);
    assert_eq!(h.state.phase(), Phase::Closed);
    assert_eq!(h.timeout(), None);
    for event in [
        Event::CallOpened,
        Event::ShutdownRequested(None),
        Event::PongReceived,
        Event::Timer,
    ] {
        h.advance(secs(100));
        assert_eq!(h.event(event), []);
    }
}

#[test]
fn closed_connection_ignores_later_events() {
    let mut h = Harness::serving(keepalive(10, 3));
    assert_eq!(h.run_until(secs(20)).len(), 2);
    assert_eq!(h.state.phase(), Phase::Closed);
    assert_eq!(h.event(Event::ShutdownRequested(None)), []);
    assert_eq!(h.event(Event::Handshaken), []);
}

#[test]
fn every_limit_at_once() {
    let mut h = Harness::serving(Limits {
        handshake_timeout: secs(1),
        keepalive: Some(KeepAlive {
            interval: secs(10),
            timeout: secs(2),
        }),
        max_idle: Some(secs(25)),
        max_age: Some(secs(100)),
        age_grace: Some(secs(10)),
        ping_policy: None,
    });
    // The client answers every ping a second later and runs one call from
    // 5 s to 50 s.
    let mut seen = Vec::new();
    let mut t = Duration::ZERO;
    while t < secs(200) && h.state.phase() != Phase::Closed {
        t += ms(500);
        h.advance(t);
        if t == secs(5) {
            seen.extend(h.event(Event::CallOpened).into_iter().map(|a| (t, a)));
        }
        if t == secs(50) {
            seen.extend(h.event(Event::CallEnded).into_iter().map(|a| (t, a)));
        }
        seen.extend(h.event(Event::Timer).into_iter().map(|a| (t, a)));
        if seen
            .iter()
            .any(|&(at, a)| a == Action::SendPing && at + secs(1) == t)
        {
            seen.extend(h.event(Event::PongReceived).into_iter().map(|a| (t, a)));
        }
    }
    let pings: Vec<_> = seen
        .iter()
        .filter(|(_, a)| *a == Action::SendPing)
        .map(|(t, _)| *t)
        .collect();
    let expected: Vec<_> = (0..10).map(|n| secs(10 + 11 * n)).collect();
    assert_eq!(pings, expected);
    let rest: Vec<_> = seen
        .iter()
        .filter(|(_, a)| *a != Action::SendPing)
        .copied()
        .collect();
    // Idle 25 s after the call ended at 50 s; pings go on during the drain,
    // and the age grace ends it.
    assert_eq!(
        rest,
        [
            (secs(75), Action::GoAway(DrainReason::Idle)),
            (secs(76), Action::CloseWhenIdle),
            (secs(110), Action::Close(CloseReason::AgeGraceExpired)),
        ]
    );
    assert_eq!(h.state.phase(), Phase::Closed);
    assert_eq!(h.state.drain_reason(), Some(DrainReason::Idle));
}

// --- A requested drain (a replaced configuration) ---------------------------

#[test]
fn a_requested_drain_before_the_handshake_closes() {
    let mut h = Harness::new(limits());
    assert_eq!(
        h.event(Event::DrainRequested(None)),
        [Action::Close(CloseReason::DrainedBeforeHandshake)]
    );
    assert_eq!(h.state.phase(), Phase::Closed);
}

#[test]
fn a_requested_drain_goes_away_and_waits_for_the_calls() {
    let mut h = Harness::serving(limits());
    h.event(Event::CallOpened);
    assert_eq!(
        h.event(Event::DrainRequested(None)),
        [Action::GoAway(DrainReason::Requested)]
    );
    assert_eq!(h.state.drain_reason(), Some(DrainReason::Requested));
    // No grace: only the wait for the GOAWAY's acknowledgement.
    assert_eq!(h.timeout(), Some(GOAWAY_ACK_WAIT));
    assert_eq!(h.event(Event::DrainRequested(None)), []);
    assert_eq!(h.state.phase(), Phase::Draining);
    // The open call has no deadline: past the wait, the connection closes
    // only once its streams are gone, which the driver checks.
    assert_eq!(h.tick(GOAWAY_ACK_WAIT), [Action::CloseWhenIdle]);
    assert_eq!(h.timeout(), None, "no grace: no deadline for the calls");
    assert_eq!(h.tick(secs(100_000)), []);
    assert_eq!(h.state.phase(), Phase::Draining);
}

#[test]
fn a_requested_drain_closes_when_its_grace_ends() {
    let mut h = Harness::serving(limits());
    h.event(Event::CallOpened);
    assert_eq!(
        h.event(Event::DrainRequested(Some(secs(10)))),
        [Action::GoAway(DrainReason::Requested)]
    );
    assert_eq!(h.state.poll_timeout(), Some(h.at(GOAWAY_ACK_WAIT)));
    assert_eq!(h.tick(GOAWAY_ACK_WAIT), [Action::CloseWhenIdle]);
    assert_eq!(h.state.poll_timeout(), Some(h.at(secs(10))));
    // A shorter grace later wins; a longer one doesn't.
    h.now = h.at(secs(1));
    assert_eq!(h.event(Event::DrainRequested(Some(secs(3)))), []);
    assert_eq!(h.state.poll_timeout(), Some(h.at(secs(4))));
    assert_eq!(h.event(Event::DrainRequested(Some(secs(60)))), []);
    assert_eq!(h.state.poll_timeout(), Some(h.at(secs(4))));
    assert_eq!(h.tick(ms(3999)), []);
    assert_eq!(
        h.tick(secs(4)),
        [Action::Close(CloseReason::DrainGraceExpired)]
    );
}

#[test]
fn a_shutdown_drain_can_be_cut_short_by_a_requested_grace() {
    let mut h = Harness::serving(limits());
    assert_eq!(
        h.event(Event::ShutdownRequested(None)),
        [Action::GoAway(DrainReason::Shutdown)]
    );
    assert_eq!(h.event(Event::DrainRequested(Some(secs(2)))), []);
    assert_eq!(h.state.drain_reason(), Some(DrainReason::Shutdown));
    assert_eq!(
        h.tick(secs(2)),
        [Action::Close(CloseReason::DrainGraceExpired)]
    );
}

// --- The GOAWAY's acknowledgement --------------------------------------------

#[test]
fn an_unacknowledged_goaway_closes_an_idle_connection() {
    let mut h = Harness::serving(limits());
    assert_eq!(
        h.event(Event::ShutdownRequested(None)),
        [Action::GoAway(DrainReason::Shutdown)]
    );
    assert_eq!(h.timeout(), Some(GOAWAY_ACK_WAIT));
    assert_eq!(h.tick(GOAWAY_ACK_WAIT - ms(1)), []);
    assert_eq!(h.tick(GOAWAY_ACK_WAIT), [Action::CloseWhenIdle]);
    assert_eq!(h.timeout(), None, "waits for the driver");
    // The driver sent the final GOAWAY: closed when it's out, or soon.
    assert_eq!(h.event(Event::FinalGoAwaySent), []);
    assert_eq!(h.timeout(), Some(GOAWAY_ACK_WAIT * 2));
    assert_eq!(h.event(Event::FinalGoAwaySent), [], "once");
    assert_eq!(h.timeout(), Some(GOAWAY_ACK_WAIT * 2));
    assert_eq!(
        h.tick(GOAWAY_ACK_WAIT * 2),
        [Action::Close(CloseReason::GoAwayNotSent)]
    );
    assert_eq!(h.state.phase(), Phase::Closed);
}

#[test]
fn the_final_goaway_out_ends_the_connection() {
    let mut h = Harness::serving(limits());
    h.event(Event::DrainRequested(None));
    assert_eq!(h.tick(GOAWAY_ACK_WAIT), [Action::CloseWhenIdle]);
    h.event(Event::FinalGoAwaySent);
    assert_eq!(h.event(Event::Ended), []);
    assert_eq!(h.state.phase(), Phase::Closed);
    assert_eq!(h.timeout(), None);
}

#[test]
fn every_graceful_drain_waits_for_its_acknowledgement_once() {
    for (event, reason) in [
        (Event::ShutdownRequested(None), DrainReason::Shutdown),
        (Event::DrainRequested(None), DrainReason::Requested),
    ] {
        let mut h = Harness::serving(limits());
        h.event(Event::CallOpened);
        assert_eq!(h.event(event), [Action::GoAway(reason)]);
        // A second drain doesn't restart the wait.
        h.advance(ms(500));
        assert_eq!(h.event(Event::ShutdownRequested(None)), []);
        assert_eq!(h.timeout(), Some(GOAWAY_ACK_WAIT));
        // The calls in flight keep running: closing waits for them, with
        // no deadline of its own.
        assert_eq!(h.tick(GOAWAY_ACK_WAIT), [Action::CloseWhenIdle]);
        assert_eq!(h.timeout(), None);
        assert_eq!(h.tick(secs(100_000)), []);
        assert_eq!(h.state.phase(), Phase::Draining);
    }
}

#[test]
fn too_many_pings_closes_without_the_acknowledgement_wait() {
    let mut h = Harness::serving(policy(300, false));
    let mut seen = Vec::new();
    for n in 0..4 {
        h.advance(secs(n));
        seen.extend(h.event(Event::PingReceived { calls_open: false }));
    }
    assert_eq!(seen, [Action::TooManyPings]);
    assert_eq!(
        h.run_until(secs(100)),
        [(
            secs(3) + CALM_GRACE,
            Action::Close(CloseReason::TooManyPings)
        )]
    );
}

// Ping enforcement.

fn policy(min_time: u64, permit_without_stream: bool) -> Limits {
    Limits {
        ping_policy: Some(PingPolicy {
            min_time: secs(min_time),
            permit_without_stream,
        }),
        ..limits()
    }
}

fn ping(h: &mut Harness, at: Duration, calls_open: bool) -> Vec<Action> {
    h.advance(at);
    h.event(Event::PingReceived { calls_open })
}

#[test]
fn the_fourth_ping_too_soon_is_too_many() {
    let mut h = Harness::serving(policy(300, false));
    // The first ping is free; the next three come too soon.
    for i in 0..3 {
        assert_eq!(ping(&mut h, secs(i), true), [], "ping {}", i + 1);
    }
    assert_eq!(ping(&mut h, secs(3), true), [Action::TooManyPings]);
    assert_eq!(h.state.phase(), Phase::Draining);
    assert_eq!(h.state.drain_reason(), Some(DrainReason::TooManyPings));
    // Closed if the client doesn't go.
    assert_eq!(h.timeout(), Some(secs(4)));
    assert_eq!(h.tick(secs(4)), [Action::Close(CloseReason::TooManyPings)]);
    assert_eq!(h.state.phase(), Phase::Closed);
}

#[test]
fn pings_min_time_apart_are_fine() {
    let mut h = Harness::serving(policy(300, false));
    for i in 0..10 {
        assert_eq!(ping(&mut h, secs(300 * i), true), [], "ping {}", i + 1);
    }
    // Late strikes don't add up with pings well apart between them.
    let mut h = Harness::serving(policy(300, false));
    for (at, strike) in [(0, false), (1, true), (2, true), (302, false)] {
        assert_eq!(
            ping(&mut h, secs(at), true),
            [],
            "ping at {at}, strike {strike}"
        );
    }
    assert_eq!(
        h.state.ping_strikes, 2,
        "strikes stay until the server sends"
    );
    assert_eq!(ping(&mut h, secs(303), true), [Action::TooManyPings]);
}

#[test]
fn sending_headers_or_data_starts_afresh() {
    let mut h = Harness::serving(policy(300, false));
    for i in 0..3 {
        assert_eq!(ping(&mut h, secs(i), true), []);
    }
    h.advance(secs(3));
    assert_eq!(h.event(Event::ResponseSent), []);
    // Free again, then three more strikes.
    for i in 4..7 {
        assert_eq!(ping(&mut h, secs(i), true), [], "ping at {i}");
    }
    assert_eq!(ping(&mut h, secs(7), true), [Action::TooManyPings]);
}

#[test]
fn without_calls_pings_need_permission() {
    // Not permitted: with no call open, even min_time apart is too soon.
    let mut h = Harness::serving(policy(300, false));
    for i in 0..3 {
        assert_eq!(ping(&mut h, secs(400 * i), false), []);
    }
    assert_eq!(ping(&mut h, secs(1200), false), [Action::TooManyPings]);
    // ...but once every two hours is fine.
    let mut h = Harness::serving(policy(300, false));
    let two_hours = IDLE_MIN_TIME.as_secs();
    for i in 0..5 {
        assert_eq!(ping(&mut h, secs(two_hours * i), false), []);
    }
    // Permitted: min_time apart is fine with no call open.
    let mut h = Harness::serving(policy(300, true));
    for i in 0..5 {
        assert_eq!(ping(&mut h, secs(300 * i), false), []);
    }
}

#[test]
fn no_policy_lets_the_client_ping_at_will() {
    let mut h = Harness::serving(limits());
    for i in 0..100 {
        assert_eq!(ping(&mut h, ms(i), false), []);
    }
}

#[test]
fn pings_count_while_draining_and_once_too_many() {
    let mut h = Harness::serving(policy(300, false));
    assert_eq!(
        h.event(Event::ShutdownRequested(None)),
        [Action::GoAway(DrainReason::Shutdown)]
    );
    // Within the wait for the GOAWAY's acknowledgement.
    for i in 0..3 {
        assert_eq!(ping(&mut h, ms(100 * i), true), []);
    }
    assert_eq!(ping(&mut h, ms(300), true), [Action::TooManyPings]);
    // Already going: more pings change nothing.
    assert_eq!(ping(&mut h, ms(300), true), []);
}

#[test]
fn a_shutdown_with_a_limit_closes_the_connection_once_it_passes() {
    let mut h = Harness::serving(limits());
    h.event(Event::CallOpened);
    assert_eq!(
        h.event(Event::ShutdownRequested(Some(secs(3)))),
        [Action::GoAway(DrainReason::Shutdown)]
    );
    // Asked again (HTTP/2 and HTTP/3 share the core): the sooner wins, and
    // no second GOAWAY goes out.
    assert_eq!(h.event(Event::ShutdownRequested(Some(secs(2)))), []);
    assert_eq!(h.event(Event::ShutdownRequested(Some(secs(5)))), []);
    assert_eq!(h.event(Event::ShutdownRequested(None)), []);
    // The GOAWAY's acknowledgement wait comes first; the call holds it.
    let seen = h.run_until(secs(10));
    assert_eq!(
        seen.last(),
        Some(&(secs(2), Action::Close(CloseReason::ShutdownGraceExpired)))
    );
    assert_eq!(h.state.phase(), Phase::Closed);
    assert_eq!(h.timeout(), None);
}

#[test]
fn a_shutdown_with_a_limit_on_a_draining_connection_sets_it() {
    let mut h = Harness::serving(limits());
    h.event(Event::CallOpened);
    h.event(Event::DrainRequested(None));
    assert_eq!(h.event(Event::ShutdownRequested(Some(secs(4)))), []);
    assert_eq!(h.state.drain_reason(), Some(DrainReason::Requested));
    let seen = h.run_until(secs(10));
    assert_eq!(
        seen.last(),
        Some(&(secs(4), Action::Close(CloseReason::ShutdownGraceExpired)))
    );
    // Before the handshake, a shutdown closes at once, limit or not.
    let mut h = Harness::new(limits());
    assert_eq!(
        h.event(Event::ShutdownRequested(Some(secs(4)))),
        [Action::Close(CloseReason::ShutdownBeforeHandshake)]
    );
}

/// Without keep-alive, reads and pongs change nothing.
#[test]
fn reads_and_pongs_without_keepalive_change_nothing() {
    let mut h = Harness::serving(limits());
    h.advance(secs(5));
    let at = h.now;
    assert_eq!(h.event(Event::Read(at)), []);
    assert_eq!(h.event(Event::PongReceived), []);
    assert_eq!(h.state.phase(), Phase::Serving);
    assert_eq!(h.timeout(), None);
}
