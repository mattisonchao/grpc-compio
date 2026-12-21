//! GOAWAY.

use super::*;

#[test]
fn goaway_drains_then_closes_when_the_last_stream_ends() {
    let mut h = H::ready(config());
    h.open(1);
    h.open(1);
    let goaway = Event::GoAway {
        conn: 1,
        too_many_pings: false,
    };
    assert_eq!(h.ev(goaway.clone()), ["publish", "state idle"]);
    assert!(h.usable().is_empty(), "takes no new calls");
    assert!(h.ev(goaway).is_empty(), "a second GOAWAY changes nothing");
    assert!(h.end(1).is_empty());
    assert_eq!(h.end(1), ["close 1: Unavailable the connection drained"]);
    assert_eq!(h.sc.keep_alive_interval(), None);
}

#[test]
fn a_call_after_goaway_dials_a_new_connection_without_backoff() {
    let mut h = H::ready(config());
    h.open(1);
    h.ev(Event::GoAway {
        conn: 1,
        too_many_pings: false,
    });
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2", "state connecting"]);
    assert_eq!(h.done(2), ["publish", "state ready"]);
    assert_eq!(h.usable(), [2]);
    assert!(h.end(1)[0].starts_with("close 1"));
    assert!(matches!(h.sc.state(), SubchannelState::Ready));
}

/// A failed reconnect leaves the draining connection and its call alone,
/// and the subchannel fails (and backs off) as with nothing up (#146).
#[test]
fn a_failed_dial_beside_a_draining_connection_keeps_it_and_fails() {
    let mut h = H::ready(config());
    h.open(1);
    h.ev(Event::GoAway {
        conn: 1,
        too_many_pings: false,
    });
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2", "state connecting"]);
    assert_eq!(h.fail(2, "refused"), ["state failure: refused"]);
    // In backoff: neither a call nor a connect dials again.
    assert!(h.ev(Event::StreamWanted).is_empty());
    assert!(h.ev(Event::Connect).is_empty());
    // After the backoff, a connect dials, though conn 1 still drains.
    let backoff = h.timeout().unwrap() - h.elapsed();
    assert_eq!(h.advance(backoff), ["state idle"]);
    assert_eq!(h.ev(Event::Connect), ["dial 3", "state connecting"]);
    // The call on conn 1 ends normally; then conn 1 closes.
    assert_eq!(h.end(1), ["close 1: Unavailable the connection drained"]);
}

#[test]
fn goaway_on_one_of_two_connections_stays_ready() {
    let mut h = H::ready(scaling(2));
    h.limit(1, 1);
    h.open(1);
    h.ev(Event::StreamWanted);
    h.done(2);
    let goaway = Event::GoAway {
        conn: 1,
        too_many_pings: false,
    };
    assert_eq!(h.ev(goaway), ["publish"]);
    assert_eq!(h.usable(), [2]);
}

// Connection scaling.

#[test]
fn the_server_limit_is_unknown_until_its_settings() {
    let mut h = H::ready(scaling(3));
    for _ in 0..100 {
        h.open(1);
    }
    assert!(h.ev(Event::StreamWanted).is_empty(), "no limit yet");
    assert_eq!(h.sc.load(1), Some((100, u32::MAX)));
}

#[test]
fn a_full_connection_opens_another_up_to_the_max() {
    let mut h = H::ready(scaling(3));
    h.limit(1, 2);
    h.open(1);
    assert!(h.ev(Event::StreamWanted).is_empty(), "a stream to spare");
    h.open(1);
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2"]);
    assert!(h.ev(Event::StreamWanted).is_empty(), "one dial at a time");
    assert_eq!(h.done(2), ["publish"]);
    assert_eq!(h.usable(), [1, 2]);
    h.limit(2, 2);
    h.open(2);
    h.open(2);
    assert_eq!(h.ev(Event::StreamWanted), ["dial 3"]);
    h.done(3);
    h.limit(3, 2);
    h.open(3);
    h.open(3);
    assert!(h.ev(Event::StreamWanted).is_empty(), "at max_connections");
    assert_eq!(h.usable(), [1, 2, 3]);
    // A stream ends: it has a spare again, and no dial is needed.
    h.end(2);
    assert!(h.ev(Event::StreamWanted).is_empty());
}

#[test]
fn calls_wait_for_another_connection_only_while_one_may_come() {
    let mut h = H::ready(scaling(2));
    assert!(h.sc.may_grow(h.now));
    h.limit(1, 1);
    h.open(1);
    h.ev(Event::StreamWanted);
    assert!(h.sc.may_grow(h.now), "dialing");
    h.fail(2, "refused");
    assert!(!h.sc.may_grow(h.now), "backing off");
    h.now += SEC;
    assert!(h.sc.may_grow(h.now));
    h.ev(Event::StreamWanted);
    h.done(3);
    assert!(!h.sc.may_grow(h.now), "at the max");
    assert!(
        !H::ready(config()).sc.may_grow(h.now),
        "one connection by default"
    );
}

#[test]
fn one_connection_by_default() {
    let mut h = H::ready(config());
    h.limit(1, 1);
    h.open(1);
    assert!(h.ev(Event::StreamWanted).is_empty());
}

#[test]
fn a_failed_extra_dial_waits_before_the_next() {
    let mut h = H::ready(scaling(2));
    h.limit(1, 1);
    h.open(1);
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2"]);
    assert!(h.fail(2, "refused").is_empty(), "still ready on conn 1");
    assert!(matches!(h.sc.state(), SubchannelState::Ready));
    assert_eq!(h.timeout(), None, "nothing to wake for");
    h.now += 999 * MS;
    assert!(h.ev(Event::StreamWanted).is_empty());
    h.now += MS;
    assert_eq!(h.ev(Event::StreamWanted), ["dial 3"]);
}

#[test]
fn an_extra_dial_that_fails_after_the_last_connection_ended_backs_off() {
    let mut h = H::ready(scaling(2));
    h.limit(1, 1);
    h.open(1);
    h.ev(Event::StreamWanted);
    let status = Status::unavailable("reset");
    assert_eq!(
        h.ev(Event::Closed { conn: 1, status }),
        ["publish", "state connecting"]
    );
    assert_eq!(h.fail(2, "refused"), ["state failure: refused"]);
}

#[test]
fn deadlines_are_the_earliest_of_all() {
    let mut h = H::ready(SubchannelConfig {
        max_connections: 2,
        ..keep_alive(true)
    });
    assert_eq!(h.timeout(), Some(10 * SEC));
    h.limit(1, 1);
    h.open(1);
    h.now += 2 * SEC;
    h.ev(Event::StreamWanted);
    // The ping of conn 1 at 10 s comes before the dial deadline at 22 s.
    assert_eq!(h.timeout(), Some(10 * SEC));
    h.advance(8 * SEC);
    assert_eq!(h.timeout(), Some(15 * SEC));
}

#[test]
fn choose_takes_the_first_with_a_spare_stream() {
    assert_eq!(choose([]), None);
    assert_eq!(
        choose([(1, 2), (0, 2)]),
        Some(Choice {
            index: 0,
            spare: true,
            busy: false
        })
    );
    assert_eq!(
        choose([(2, 2), (0, 2)]),
        Some(Choice {
            index: 1,
            spare: true,
            busy: false
        })
    );
    assert_eq!(
        choose([(3, 2), (2, 2), (2, 2)]),
        Some(Choice {
            index: 1,
            spare: false,
            busy: true
        })
    );
}
