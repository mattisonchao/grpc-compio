//! Exact event sequences for the subchannel state machine, with fake time.

use std::time::{Duration, Instant};

use super::*;

const MS: Duration = Duration::from_millis(1);
const SEC: Duration = Duration::from_secs(1);

/// A subchannel and a fake clock.
struct H {
    sc: Subchannel,
    start: Instant,
    now: Instant,
}

fn config() -> SubchannelConfig {
    SubchannelConfig {
        target: "10.0.0.1:50051".into(),
        connect_timeout: None,
        keep_alive: None,
        max_connections: 1,
        backoff: BackoffConfig {
            jitter: 0.0,
            ..BackoffConfig::default()
        },
        group: None,
        idle_extras: None,
    }
}

fn keep_alive(while_idle: bool) -> SubchannelConfig {
    SubchannelConfig {
        target: "10.0.0.1:50051".into(),
        keep_alive: Some(KeepAliveConfig {
            interval: 10 * SEC,
            timeout: 5 * SEC,
            while_idle,
            max_pings_without_data: 0,
        }),
        ..config()
    }
}

fn scaling(max: usize) -> SubchannelConfig {
    SubchannelConfig {
        target: "10.0.0.1:50051".into(),
        max_connections: max,
        ..config()
    }
}

fn show(action: &Action) -> String {
    match action {
        Action::Dial { conn } => format!("dial {conn}"),
        Action::CancelDial { conn } => format!("cancel {conn}"),
        Action::SendPing { conn } => format!("ping {conn}"),
        Action::Close { conn, status } => {
            format!("close {conn}: {:?} {}", status.code(), status.message())
        }
        Action::Publish => "publish".into(),
        Action::State(state) => format!("state {}", show_state(state)),
    }
}

fn show_state(state: &SubchannelState) -> String {
    match state {
        SubchannelState::Idle => "idle".into(),
        SubchannelState::Connecting => "connecting".into(),
        SubchannelState::Ready => "ready".into(),
        SubchannelState::TransientFailure(status) => format!("failure: {}", status.message()),
    }
}

impl H {
    fn new(config: SubchannelConfig) -> Self {
        let start = Instant::now();
        H {
            sc: Subchannel::new(config, 1),
            start,
            now: start,
        }
    }

    fn ev(&mut self, event: Event) -> Vec<String> {
        let mut out = Vec::new();
        self.sc.handle(event, self.now, &mut out);
        out.iter().map(show).collect()
    }

    /// Moves the clock on by `by` and ticks.
    fn advance(&mut self, by: Duration) -> Vec<String> {
        self.now += by;
        self.ev(Event::Tick)
    }

    /// The next deadline, from the start.
    fn timeout(&self) -> Option<Duration> {
        self.sc.poll_timeout().map(|t| t - self.start)
    }

    fn elapsed(&self) -> Duration {
        self.now - self.start
    }

    fn done(&mut self, conn: ConnId) -> Vec<String> {
        self.ev(Event::DialDone {
            conn,
            result: Ok(()),
        })
    }

    fn fail(&mut self, conn: ConnId, why: &str) -> Vec<String> {
        self.ev(Event::DialDone {
            conn,
            result: Err(Status::unavailable(why)),
        })
    }

    fn open(&mut self, conn: ConnId) -> Vec<String> {
        self.ev(Event::StreamOpened { conn })
    }

    fn end(&mut self, conn: ConnId) -> Vec<String> {
        self.ev(Event::StreamClosed { conn })
    }

    fn limit(&mut self, conn: ConnId, limit: u32) -> Vec<String> {
        self.ev(Event::StreamLimit {
            conn,
            limit: Some(limit),
        })
    }

    /// Connects conn 1.
    fn ready(config: SubchannelConfig) -> Self {
        let mut h = H::new(config);
        assert_eq!(h.ev(Event::Connect), ["dial 1", "state connecting"]);
        assert_eq!(h.done(1), ["publish", "state ready"]);
        h
    }

    fn usable(&self) -> Vec<ConnId> {
        self.sc.usable().collect()
    }
}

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

// Keep-alive.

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

// GOAWAY.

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

// Connection groups.

fn group(max: usize) -> SubchannelConfig {
    SubchannelConfig {
        max_connections: max,
        group: Some(GroupConfig::default()),
        ..config()
    }
}

#[test]
fn busy_is_three_quarters_of_the_stream_limit() {
    assert_eq!(busy_at(100), 75);
    assert_eq!(busy_at(u32::MAX), 75, "100 when the server sets none");
    assert_eq!(busy_at(4), 3);
    assert_eq!(busy_at(10), 8);
    assert_eq!(busy_at(1), 1);
    assert_eq!(busy_at(0), 1);
}

#[test]
fn choose_least_takes_the_fewest_streams_and_ties_in_turn() {
    assert_eq!(choose_least([], 0), None);
    let pick = |loads: &[(u32, u32)], turn| choose_least(loads.iter().copied(), turn).unwrap();
    assert_eq!(pick(&[(3, 100), (1, 100), (2, 100)], 0).index, 1);
    // Ties go in turn.
    let tied = [(1, 100), (2, 100), (1, 100), (1, 100)];
    let order: Vec<usize> = (0..6).map(|turn| pick(&tied, turn).index).collect();
    assert_eq!(order, [0, 2, 3, 0, 2, 3]);
    // A full connection is passed over even with fewer streams (a smaller
    // limit).
    let choice = pick(&[(2, 2), (5, 100)], 0);
    assert_eq!((choice.index, choice.spare, choice.busy), (1, true, false));
    // Busy at 3/4 of its limit: the call still goes, and the group grows.
    let choice = pick(&[(3, 4), (4, 4)], 0);
    assert_eq!((choice.index, choice.spare, choice.busy), (0, true, true));
    // Every one full: the least busy, with no spare.
    let choice = pick(&[(5, 4), (4, 4)], 0);
    assert_eq!((choice.index, choice.spare, choice.busy), (1, false, true));
}

#[test]
fn a_group_grows_when_every_connection_is_busy() {
    let mut h = H::ready(group(3));
    h.limit(1, 4);
    h.open(1);
    h.open(1);
    assert!(h.ev(Event::StreamWanted).is_empty(), "2 of 4: not busy");
    h.open(1);
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2"], "3 of 4: busy");
    assert!(h.ev(Event::StreamWanted).is_empty(), "one dial at a time");
    h.done(2);
    h.limit(2, 4);
    assert!(h.ev(Event::StreamWanted).is_empty(), "conn 2 is free");
    for _ in 0..3 {
        h.open(2);
    }
    assert_eq!(h.ev(Event::StreamWanted), ["dial 3"]);
    h.done(3);
    h.limit(3, 4);
    for _ in 0..3 {
        h.open(3);
    }
    assert!(h.ev(Event::StreamWanted).is_empty(), "at the max");
}

#[test]
fn a_group_with_no_stream_limit_is_busy_at_75() {
    let mut h = H::ready(group(2));
    for _ in 0..74 {
        h.open(1);
    }
    assert!(h.ev(Event::StreamWanted).is_empty());
    h.open(1);
    assert_eq!(h.ev(Event::StreamWanted), ["dial 2"]);
}

#[test]
fn an_idle_extra_connection_closes_after_30_seconds() {
    let mut h = H::ready(group(2));
    h.limit(1, 4);
    for _ in 0..3 {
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
fn the_oldest_connection_of_a_group_never_idles_out() {
    let mut h = H::ready(group(2));
    h.limit(1, 4);
    for _ in 0..3 {
        h.open(1);
    }
    h.ev(Event::StreamWanted);
    h.done(2);
    h.open(2);
    for _ in 0..3 {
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
fn connections_out_of_a_group_never_idle_out() {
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

/// A dial that fails while the only other connection drains leaves the
/// subchannel idle, not failed: the next call dials again.
#[test]
fn a_failed_dial_beside_a_draining_connection() {
    let mut h = H::ready(scaling(2));
    h.open(1);
    h.ev(Event::GoAway {
        conn: 1,
        too_many_pings: false,
    });
    let out = h.ev(Event::StreamWanted);
    assert_eq!(out, ["dial 2", "state connecting"]);
    assert_eq!(h.fail(2, "refused"), ["state idle"]);
    assert_eq!(h.sc.load(1), Some((1, u32::MAX)));
}
