use super::*;

#[test]
fn starts_idle_with_nothing_to_wait_for() {
    let h = H::new(config());
    assert!(matches!(h.sc.state(), SubchannelState::Idle));
    assert_eq!(h.timeout(), None);
    assert!(h.usable().is_empty());
}

#[test]
fn connect_dials_once() {
    let mut h = H::new(config());
    assert_eq!(h.ev(Event::Connect), ["dial 1", "state connecting"]);
    assert_eq!(h.timeout(), Some(20 * SEC), "the connect timeout");
    assert!(h.ev(Event::Connect).is_empty(), "already dialing");
    assert!(h.ev(Event::StreamWanted).is_empty(), "already dialing");
    assert_eq!(h.done(1), ["publish", "state ready"]);
    assert_eq!(h.usable(), [1]);
    assert_eq!(h.sc.load(1), Some((0, u32::MAX)));
    assert_eq!(h.timeout(), None);
    assert!(h.ev(Event::Connect).is_empty(), "already up");
}

#[test]
fn a_failed_dial_backs_off_then_goes_idle() {
    let mut h = H::new(config());
    h.ev(Event::Connect);
    assert_eq!(h.fail(1, "refused"), ["state failure: refused"]);
    assert_eq!(h.timeout(), Some(SEC));
    assert!(h.ev(Event::Connect).is_empty(), "no dial during backoff");
    assert!(h.advance(999 * MS).is_empty());
    assert_eq!(h.advance(MS), ["state idle"]);
    assert_eq!(h.timeout(), None);
    assert_eq!(h.ev(Event::Connect), ["dial 2", "state connecting"]);
}

#[test]
fn backoff_grows_with_each_failure_and_resets_on_success() {
    let mut h = H::new(config());
    let mut waits = Vec::new();
    for conn in 1..=4 {
        assert_eq!(
            h.ev(Event::Connect),
            [format!("dial {conn}"), "state connecting".into()]
        );
        h.fail(conn, "refused");
        let until = h.timeout().unwrap();
        waits.push(until - h.elapsed());
        h.now = h.start + until;
        assert_eq!(h.ev(Event::Tick), ["state idle"]);
    }
    assert_eq!(waits, [1000 * MS, 1600 * MS, 2560 * MS, 4096 * MS]);

    h.ev(Event::Connect);
    h.done(5);
    assert_eq!(
        h.ev(Event::Closed {
            conn: 5,
            status: Status::unavailable("reset")
        }),
        ["publish", "state idle"]
    );
    h.ev(Event::Connect);
    h.fail(6, "refused");
    assert_eq!(
        h.timeout().unwrap() - h.elapsed(),
        SEC,
        "back to the first delay"
    );
}

#[test]
fn backoff_stops_growing_at_the_max() {
    let mut h = H::new(config());
    let mut last = Duration::ZERO;
    for conn in 1..=15 {
        h.ev(Event::Connect);
        h.fail(conn, "refused");
        let until = h.timeout().unwrap();
        last = until - h.elapsed();
        h.now = h.start + until;
        h.ev(Event::Tick);
    }
    assert_eq!(last, 120 * SEC);
}

#[test]
fn a_dial_that_takes_too_long_is_given_up() {
    let mut h = H::new(config());
    h.ev(Event::Connect);
    assert!(h.advance(20 * SEC - MS).is_empty());
    assert_eq!(
        h.advance(MS),
        [
            "cancel 1",
            "state failure: timed out connecting to 10.0.0.1:50051 after 20000 ms"
        ]
    );
    // It finishes after all: closed, not used.
    assert_eq!(h.done(1), ["close 1: Cancelled the subchannel was closed"]);
    assert!(h.usable().is_empty());
}

#[test]
fn a_connection_that_ends_goes_idle_without_backoff() {
    let mut h = H::ready(config());
    let status = Status::unavailable("connection reset");
    assert_eq!(
        h.ev(Event::Closed { conn: 1, status }),
        ["publish", "state idle"]
    );
    assert_eq!(h.timeout(), None);
    assert_eq!(h.ev(Event::Connect), ["dial 2", "state connecting"]);
}

#[test]
fn closed_while_dialing_counts_as_a_failed_dial() {
    let mut h = H::new(config());
    h.ev(Event::Connect);
    let status = Status::unavailable("handshake failed");
    assert_eq!(
        h.ev(Event::Closed { conn: 1, status }),
        ["state failure: handshake failed"]
    );
}

#[test]
fn events_for_unknown_connections_are_ignored() {
    let mut h = H::ready(config());
    assert!(h.open(9).is_empty());
    assert!(h.end(9).is_empty());
    assert!(h.ev(Event::PingAcked { conn: 9 }).is_empty());
    assert!(
        h.ev(Event::GoAway {
            conn: 9,
            too_many_pings: false
        })
        .is_empty()
    );
    let status = Status::unavailable("x");
    assert!(h.ev(Event::Closed { conn: 9, status }).is_empty());
    assert_eq!(h.usable(), [1]);
}

#[test]
fn close_all_closes_and_cancels_everything() {
    let mut h = H::ready(scaling(2));
    h.limit(1, 1);
    h.open(1);
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2"]);
    let status = Status::cancelled("channel closed");
    assert_eq!(
        h.ev(Event::CloseAll { status }),
        [
            "close 1: Cancelled channel closed",
            "cancel 2",
            "publish",
            "state idle"
        ]
    );
    assert!(h.usable().is_empty());
    assert_eq!(h.timeout(), None);
    assert_eq!(h.ev(Event::Connect), ["dial 3", "state connecting"]);
}

#[test]
fn close_all_while_backing_off_allows_an_immediate_dial() {
    let mut h = H::new(config());
    h.ev(Event::Connect);
    h.fail(1, "refused");
    let status = Status::cancelled("channel closed");
    assert_eq!(h.ev(Event::CloseAll { status }), ["state idle"]);
    assert_eq!(h.ev(Event::Connect), ["dial 2", "state connecting"]);
}

#[test]
fn drain_lets_calls_finish_and_never_dials_again() {
    let mut h = H::ready(scaling(3));
    h.limit(1, 1);
    h.open(1);
    h.ev(Event::StreamWanted);
    h.done(2);
    h.limit(2, 1);
    h.open(2);
    h.ev(Event::StreamWanted);
    h.end(2);
    assert_eq!(
        h.ev(Event::Drain),
        [
            "close 2: Unavailable the connection drained",
            "cancel 3",
            "publish",
            "state idle"
        ]
    );
    assert!(h.usable().is_empty());
    assert!(h.ev(Event::Connect).is_empty());
    assert!(h.ev(Event::StreamWanted).is_empty());
    assert_eq!(h.end(1), ["close 1: Unavailable the connection drained"]);
    assert_eq!(h.timeout(), None);
}

#[test]
fn drain_while_backing_off_stays_idle() {
    let mut h = H::new(config());
    h.ev(Event::Connect);
    h.fail(1, "refused");
    assert_eq!(h.ev(Event::Drain), ["state idle"]);
    assert_eq!(h.timeout(), None);
}

#[test]
fn stop_connecting_gives_up_the_dial_and_goes_idle() {
    // The policy chose another endpoint (#157): the dial stops, and a
    // later connect dials again.
    let mut h = H::new(config());
    h.ev(Event::Connect);
    assert_eq!(h.ev(Event::StopConnecting), ["cancel 1", "state idle"]);
    assert_eq!(h.timeout(), None);
    assert!(h.ev(Event::StopConnecting).is_empty(), "nothing to stop");
    assert_eq!(h.ev(Event::Connect), ["dial 2", "state connecting"]);
    // A connection that is up stays.
    assert_eq!(h.done(2), ["publish", "state ready"]);
    assert!(h.ev(Event::StopConnecting).is_empty());
    assert_eq!(h.usable(), [2]);
}
