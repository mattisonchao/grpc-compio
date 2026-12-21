//! Idle extra connections (steered connections).

use super::*;

fn extras(max: usize) -> SubchannelConfig {
    SubchannelConfig {
        max_connections: max,
        idle_extras: Some(30 * SEC),
        ..config()
    }
}

#[test]
fn an_idle_extra_connection_closes_after_30_seconds() {
    let mut h = H::ready(extras(2));
    h.limit(1, 4);
    for _ in 0..4 {
        h.open(1);
    }
    h.ev(Event::StreamWanted);
    h.done(2);
    assert_eq!(h.usable(), [1, 2]);
    // Conn 2 has never had a stream: idle since it came up.
    assert_eq!(h.timeout(), Some(30 * SEC));
    h.now += 10 * SEC;
    h.open(2);
    assert_eq!(h.timeout(), None, "busy");
    h.now += 5 * SEC;
    h.end(2);
    assert_eq!(h.timeout(), Some(45 * SEC));
    assert!(h.advance(29 * SEC).is_empty());
    assert_eq!(
        h.advance(SEC),
        ["close 2: Unavailable the connection was idle", "publish"]
    );
    assert_eq!(h.usable(), [1]);
    assert!(matches!(h.sc.state(), SubchannelState::Ready));
}

#[test]
fn the_oldest_extra_connection_never_idles_out() {
    let mut h = H::ready(extras(2));
    h.limit(1, 4);
    for _ in 0..4 {
        h.open(1);
    }
    h.ev(Event::StreamWanted);
    h.done(2);
    h.open(2);
    for _ in 0..4 {
        h.end(1);
    }
    assert_eq!(h.timeout(), None, "conn 1 idles, but stays");
    // Once conn 1 is gone, conn 2 is the oldest.
    h.ev(Event::Closed {
        conn: 1,
        status: Status::unavailable("reset"),
    });
    h.end(2);
    assert_eq!(h.timeout(), None);
    assert_eq!(h.usable(), [2]);
}

#[test]
fn connections_without_idle_extras_never_idle_out() {
    let mut h = H::ready(scaling(2));
    h.limit(1, 1);
    h.open(1);
    h.ev(Event::StreamWanted);
    h.done(2);
    assert_eq!(h.timeout(), None);
}

#[test]
fn idle_extras_close_extras_but_grow_only_when_full() {
    let mut h = H::ready(SubchannelConfig {
        idle_extras: Some(30 * SEC),
        ..scaling(2)
    });
    h.limit(1, 4);
    for _ in 0..3 {
        h.open(1);
    }
    assert!(h.ev(Event::StreamWanted).is_empty(), "3 of 4: not full");
    h.open(1);
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2"], "4 of 4: full");
    h.done(2);
    assert_eq!(h.usable(), [1, 2]);
    assert_eq!(h.timeout(), Some(30 * SEC), "conn 2 idles out");
    for _ in 0..4 {
        h.end(1);
    }
    assert_eq!(
        h.advance(30 * SEC),
        ["close 2: Unavailable the connection was idle", "publish"]
    );
    assert_eq!(h.usable(), [1], "the oldest stays");
    assert_eq!(h.timeout(), None);
}

/// Fails dials in a row until the next one would back off for `failures`
/// waits, and returns how long each dial was given (gRPC's connection
/// backoff: `max(MIN_CONNECT_TIMEOUT, the wait after it fails)`).
fn dial_timeouts(h: &mut H, failures: u64) -> Vec<Duration> {
    let mut timeouts = Vec::new();
    for conn in 1..=failures {
        assert_eq!(
            h.ev(Event::Connect),
            [format!("dial {conn}"), "state connecting".into()]
        );
        timeouts.push(h.timeout().unwrap() - h.elapsed());
        h.fail(conn, "refused");
        h.now = h.start + h.timeout().unwrap();
        assert_eq!(h.ev(Event::Tick), ["state idle"]);
    }
    timeouts
}

#[test]
fn dials_get_longer_once_the_backoff_passes_the_min_connect_timeout() {
    let mut h = H::new(config());
    let timeouts = dial_timeouts(&mut h, 9);
    // Backoff 1, 1.6, 2.56, ... s: the eighth wait, 1.6^7 s, is the first
    // over 20 s.
    let backoff = |n: i32| Duration::from_secs_f64(1.6f64.powi(n));
    assert_eq!(timeouts[..7], [20 * SEC; 7]);
    assert_eq!(timeouts[7], backoff(7));
    assert_eq!(timeouts[8], backoff(8));
    // A dial that takes all of it is given up, naming it.
    h.ev(Event::Connect);
    let timeout = backoff(9);
    assert!(h.advance(timeout - MS).is_empty());
    assert_eq!(
        h.advance(MS),
        [
            "cancel 10".to_owned(),
            format!(
                "state failure: timed out connecting to 10.0.0.1:50051 after {} ms",
                timeout.as_millis()
            )
        ]
    );
}

#[test]
fn a_dial_after_a_success_gets_the_min_connect_timeout_again() {
    let mut h = H::new(config());
    dial_timeouts(&mut h, 9);
    h.ev(Event::Connect);
    h.done(10);
    h.ev(Event::Closed {
        conn: 10,
        status: Status::unavailable("reset"),
    });
    h.ev(Event::Connect);
    assert_eq!(h.timeout().unwrap() - h.elapsed(), 20 * SEC);
}

#[test]
fn a_set_connect_timeout_wins_over_the_backoff() {
    let mut h = H::new(SubchannelConfig {
        connect_timeout: Some(5 * SEC),
        ..config()
    });
    assert_eq!(dial_timeouts(&mut h, 10), [5 * SEC; 10]);
    let mut h = H::new(SubchannelConfig {
        connect_timeout: Some(60 * SEC),
        ..config()
    });
    assert_eq!(dial_timeouts(&mut h, 3), [60 * SEC; 3]);
}

/// With jitter, a dial is given exactly the wait its failure then backs
/// off for.
#[test]
fn a_dial_gets_the_jittered_wait_of_its_own_failure() {
    let mut h = H::new(SubchannelConfig {
        backoff: BackoffConfig {
            initial: 30 * SEC,
            ..BackoffConfig::default()
        },
        ..config()
    });
    for conn in 1..=5 {
        h.ev(Event::Connect);
        let timeout = h.timeout().unwrap() - h.elapsed();
        h.fail(conn, "refused");
        assert_eq!(h.timeout().unwrap() - h.elapsed(), timeout, "dial {conn}");
        h.now = h.start + h.timeout().unwrap();
        h.ev(Event::Tick);
    }
}
