//! Ping enforcement.

use super::*;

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
    // Asked again (HTTP/2 and HTTP/3 share the slot): the sooner wins, and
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
