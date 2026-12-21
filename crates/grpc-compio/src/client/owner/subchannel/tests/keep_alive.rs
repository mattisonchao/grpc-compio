//! Keep-alive.

use super::*;

#[test]
fn keep_alive_sleeps_while_no_call_is_open() {
    let mut h = H::ready(keep_alive(false));
    // It looks every interval, and sends nothing while no call is open.
    for n in 1..=6 {
        assert_eq!(h.timeout(), Some(n * 10 * SEC));
        assert!(h.advance(10 * SEC).is_empty());
    }
}

#[test]
fn keep_alive_pings_while_calls_are_open() {
    let mut h = H::ready(keep_alive(false));
    h.open(1);
    assert_eq!(h.timeout(), Some(10 * SEC));
    assert!(h.advance(10 * SEC - MS).is_empty());
    assert_eq!(h.advance(MS), ["ping 1"]);
    assert_eq!(h.timeout(), Some(15 * SEC), "the answer is due");
    h.now += 2 * SEC;
    assert!(h.ev(Event::PingAcked { conn: 1 }).is_empty());
    assert_eq!(
        h.timeout(),
        Some(22 * SEC),
        "the interval runs from the answer"
    );
    assert_eq!(h.advance(10 * SEC), ["ping 1"]);
}

#[test]
fn an_unanswered_ping_closes_the_connection_with_the_keep_alive_reason() {
    let mut h = H::ready(keep_alive(false));
    h.open(1);
    assert_eq!(h.advance(10 * SEC), ["ping 1"]);
    assert!(h.advance(5 * SEC - MS).is_empty());
    assert_eq!(
        h.advance(MS),
        [
            "close 1: Unavailable keepalive ping not acknowledged within 5000 ms",
            "publish",
            "state idle"
        ]
    );
    assert!(h.usable().is_empty());
}

#[test]
fn keep_alive_stops_pinging_when_the_last_call_ends() {
    let mut h = H::ready(keep_alive(false));
    h.open(1);
    h.end(1);
    // Due at 10 s, but nothing is open then: no ping.
    assert!(h.advance(10 * SEC).is_empty());
    assert_eq!(h.timeout(), Some(20 * SEC));
    // A call opened since: the next look pings.
    h.now += 5 * SEC;
    h.open(1);
    assert_eq!(h.advance(5 * SEC), ["ping 1"]);
}

#[test]
fn reads_push_the_next_ping_back() {
    let mut h = H::ready(keep_alive(false));
    h.open(1);
    h.now += 7 * SEC;
    let at = h.now;
    assert!(h.ev(Event::Activity { conn: 1, at }).is_empty());
    assert_eq!(h.timeout(), Some(17 * SEC));
    // An older read changes nothing.
    let at = h.start + SEC;
    h.ev(Event::Activity { conn: 1, at });
    assert_eq!(h.timeout(), Some(17 * SEC));
    assert!(h.advance(10 * SEC - MS).is_empty());
    assert_eq!(h.advance(MS), ["ping 1"]);
    // While a ping is out, reads don't move its deadline.
    let at = h.now;
    h.ev(Event::Activity { conn: 1, at });
    assert_eq!(h.timeout(), Some(22 * SEC));
}

#[test]
fn load_sets_the_stream_count() {
    let mut h = H::ready(scaling(2));
    h.limit(1, 2);
    assert!(
        h.ev(Event::Load {
            conn: 1,
            streams: 2
        })
        .is_empty()
    );
    assert_eq!(h.sc.load(1), Some((2, 2)));
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2"]);
    h.done(2);
    h.ev(Event::GoAway {
        conn: 1,
        too_many_pings: false,
    });
    assert!(
        h.ev(Event::Load {
            conn: 1,
            streams: 1
        })
        .is_empty()
    );
    assert_eq!(
        h.ev(Event::Load {
            conn: 1,
            streams: 0
        }),
        ["close 1: Unavailable the connection drained"]
    );
}

#[test]
fn keep_alive_while_idle_pings_with_no_calls() {
    let mut h = H::ready(keep_alive(true));
    assert_eq!(h.timeout(), Some(10 * SEC));
    assert_eq!(h.advance(10 * SEC), ["ping 1"]);
    h.ev(Event::PingAcked { conn: 1 });
    assert_eq!(h.advance(10 * SEC), ["ping 1"]);
}

#[test]
fn pings_stop_after_the_limit_without_data() {
    let mut config = keep_alive(true);
    if let Some(k) = &mut config.keep_alive {
        k.max_pings_without_data = 2;
    }
    let mut h = H::ready(config);
    assert_eq!(h.advance(10 * SEC), ["ping 1"]);
    h.ev(Event::PingAcked { conn: 1 });
    assert_eq!(h.advance(10 * SEC), ["ping 1"]);
    h.ev(Event::PingAcked { conn: 1 });
    // Two PINGs without data: no third, but it looks again an interval on.
    assert!(h.advance(10 * SEC).is_empty());
    assert_eq!(h.timeout(), Some(40 * SEC));
    assert!(h.advance(10 * SEC).is_empty());
    // A call sent something: pinging starts over, up to two again.
    h.ev(Event::DataSent { conn: 1 });
    assert_eq!(h.advance(10 * SEC), ["ping 1"]);
    h.ev(Event::PingAcked { conn: 1 });
    assert_eq!(h.advance(10 * SEC), ["ping 1"]);
    h.ev(Event::PingAcked { conn: 1 });
    assert!(h.advance(10 * SEC).is_empty());
    // Data sent on a connection that is gone changes nothing.
    assert!(h.ev(Event::DataSent { conn: 9 }).is_empty());
}

#[test]
fn a_late_ack_after_the_close_is_ignored() {
    let mut h = H::ready(keep_alive(true));
    h.advance(10 * SEC);
    h.advance(5 * SEC);
    assert!(h.ev(Event::PingAcked { conn: 1 }).is_empty());
}

#[test]
fn too_many_pings_doubles_the_interval() {
    let mut h = H::ready(keep_alive(true));
    let goaway = Event::GoAway {
        conn: 1,
        too_many_pings: true,
    };
    assert_eq!(
        h.ev(goaway),
        [
            "close 1: Unavailable the connection drained",
            "publish",
            "state idle"
        ]
    );
    assert_eq!(h.sc.keep_alive_interval(), Some(20 * SEC));
    h.ev(Event::Connect);
    h.done(2);
    assert_eq!(h.timeout(), Some(20 * SEC));
}

#[test]
fn each_connection_keeps_its_own_ping() {
    let mut h = H::ready(SubchannelConfig {
        max_connections: 2,
        ..keep_alive(false)
    });
    h.limit(1, 1);
    h.open(1);
    h.ev(Event::StreamWanted);
    h.now += 3 * SEC;
    h.done(2);
    h.open(2);
    assert_eq!(h.advance(7 * SEC), ["ping 1"]);
    assert_eq!(h.advance(3 * SEC), ["ping 2"]);
    h.ev(Event::PingAcked { conn: 2 });
    assert_eq!(
        h.advance(2 * SEC),
        [
            "close 1: Unavailable keepalive ping not acknowledged within 5000 ms",
            "publish"
        ]
    );
    assert_eq!(h.usable(), [2]);
    assert!(matches!(h.sc.state(), SubchannelState::Ready));
}
