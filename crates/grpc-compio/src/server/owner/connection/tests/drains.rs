//! Age and grace.

use super::*;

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
