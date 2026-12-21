//! Handshake.

use super::*;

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
