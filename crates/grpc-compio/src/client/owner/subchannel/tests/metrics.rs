use super::*;

impl H {
    fn metrics(&mut self) -> Vec<ConnMetric> {
        let mut metrics = Vec::new();
        self.sc.take_metrics(&mut metrics);
        metrics
    }
}

#[test]
fn counts_attempts_and_disconnections() {
    use ConnMetric::{ConnectFailed, Connected, Disconnected};

    let mut h = H::new(config());
    h.ev(Event::Connect);
    h.fail(1, "refused");
    assert_eq!(h.metrics(), [ConnectFailed]);
    // A dial that times out failed too.
    h.advance(SEC);
    h.ev(Event::Connect);
    h.advance(20 * SEC);
    assert_eq!(h.metrics(), [ConnectFailed]);
    // A peer that closes a connection: the first reason wins.
    h.advance(2 * SEC);
    h.ev(Event::Connect);
    let conn = 3;
    h.done(conn);
    assert_eq!(h.metrics(), [Connected]);
    h.ev(Event::Reason {
        conn,
        reason: Disconnect::GoAway(11),
    });
    h.ev(Event::Reason {
        conn,
        reason: Disconnect::Reset,
    });
    h.ev(Event::Closed {
        conn,
        status: Status::unavailable("gone"),
    });
    assert_eq!(h.metrics(), [Disconnected(Disconnect::GoAway(11))]);
    // No reason: unknown. A reason for a dial or an unknown connection is
    // ignored.
    h.ev(Event::Connect);
    h.ev(Event::Reason {
        conn: 4,
        reason: Disconnect::Reset,
    });
    h.done(4);
    h.ev(Event::Reason {
        conn: 9,
        reason: Disconnect::Reset,
    });
    h.ev(Event::Closed {
        conn: 4,
        status: Status::unavailable("gone"),
    });
    assert_eq!(h.metrics(), [Connected, Disconnected(Disconnect::Unknown)]);
    // The channel closes: a dial in progress isn't counted.
    h.ev(Event::Connect);
    h.done(5);
    h.ev(Event::CloseAll {
        status: Status::cancelled("closed"),
    });
    assert_eq!(h.metrics(), [Connected, Disconnected(Disconnect::Shutdown)]);
    h.ev(Event::Connect);
    h.ev(Event::CloseAll {
        status: Status::cancelled("closed"),
    });
    // Its dial ends anyway: given up, not counted.
    h.done(6);
    assert_eq!(h.metrics(), []);
}

#[test]
fn a_drained_or_timed_out_connection_says_why() {
    use ConnMetric::Disconnected;

    // Keep-alive gives up.
    let mut h = H::ready(keep_alive(true));
    h.metrics();
    h.advance(10 * SEC);
    h.advance(5 * SEC);
    assert_eq!(h.metrics(), [Disconnected(Disconnect::TimedOut)]);
    // Dropped by the channel: an idle connection closes now, a busy one
    // when its last stream ends, both for the shutdown.
    let mut h = H::ready(scaling(2));
    h.limit(1, 1);
    h.open(1);
    h.ev(Event::StreamWanted);
    h.done(2);
    h.metrics();
    h.ev(Event::Drain);
    assert_eq!(h.metrics(), [Disconnected(Disconnect::Shutdown)]);
    h.ev(Event::Reason {
        conn: 1,
        reason: Disconnect::Reset,
    });
    h.end(1);
    assert_eq!(h.metrics(), [Disconnected(Disconnect::Shutdown)]);
}

#[test]
fn disconnect_labels() {
    let labels: Vec<_> = [
        Disconnect::GoAway(0),
        Disconnect::GoAway(11),
        Disconnect::GoAway(0x42),
        Disconnect::Shutdown,
        Disconnect::Reset,
        Disconnect::TimedOut,
        Disconnect::Aborted,
        Disconnect::Socket,
        Disconnect::Unknown,
    ]
    .into_iter()
    .map(Disconnect::label)
    .collect();
    assert_eq!(
        labels,
        [
            "GOAWAY NO_ERROR",
            "GOAWAY ENHANCE_YOUR_CALM",
            "GOAWAY 0x42",
            "subchannel shutdown",
            "connection reset",
            "connection timed out",
            "connection aborted",
            "socket error",
            "unknown",
        ]
    );
    use std::io::ErrorKind;
    assert_eq!(
        Disconnect::of_io(ErrorKind::ConnectionReset),
        Disconnect::Reset
    );
    assert_eq!(Disconnect::of_io(ErrorKind::TimedOut), Disconnect::TimedOut);
    assert_eq!(
        Disconnect::of_io(ErrorKind::ConnectionAborted),
        Disconnect::Aborted
    );
    assert_eq!(Disconnect::of_io(ErrorKind::BrokenPipe), Disconnect::Socket);
}

/// Reports about connections that aren't up (still dialing, already up,
/// or unknown) change nothing.
#[test]
fn reports_about_connections_that_arent_up_are_ignored() {
    let mut h = H::new(config());
    assert_eq!(h.ev(Event::Connect), ["dial 1", "state connecting"]);
    assert_eq!(h.sc.load(1), None, "still dialing");
    assert!(h.limit(1, 5).is_empty());
    assert!(h.fail(9, "stray").is_empty());
    assert!(
        h.ev(Event::Load {
            conn: 9,
            streams: 1
        })
        .is_empty()
    );
    assert_eq!(h.done(1), ["publish", "state ready"]);
    assert!(h.done(1).is_empty(), "already up");
    assert_eq!(h.sc.load(1), Some((0, u32::MAX)));
}

/// A call that wants a stream on an idle subchannel connects it.
#[test]
fn a_wanted_stream_connects_an_idle_subchannel() {
    let mut h = H::new(scaling(2));
    assert_eq!(h.ev(Event::StreamWanted), ["dial 1", "state connecting"]);
}

/// A connection already draining when the channel closes or drops the
/// subchannel closes like the others, and changes no snapshot again.
#[test]
fn closing_or_draining_a_draining_connection() {
    for last in [
        Event::CloseAll {
            status: Status::cancelled("closed"),
        },
        Event::Drain,
    ] {
        let mut h = H::ready(config());
        h.open(1);
        h.ev(Event::GoAway {
            conn: 1,
            too_many_pings: false,
        });
        let closing = matches!(last, Event::CloseAll { .. });
        let out = h.ev(last);
        if closing {
            assert_eq!(out, ["close 1: Cancelled closed"]);
        } else {
            assert!(!out.iter().any(|a| a == "publish"), "{out:?}");
        }
    }
}
