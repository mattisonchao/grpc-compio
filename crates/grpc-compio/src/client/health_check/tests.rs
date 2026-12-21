use std::time::Duration;

use super::*;

fn backoff() -> BackoffConfig {
    BackoffConfig {
        initial: Duration::from_secs(1),
        multiplier: 2.0,
        jitter: 0.0,
        max: Duration::from_secs(60),
    }
}

struct Harness {
    check: HealthCheck,
    t0: Instant,
}

impl Harness {
    fn new() -> Self {
        Harness {
            check: HealthCheck::new("echo.Echo", backoff(), 7),
            t0: Instant::now(),
        }
    }

    fn at(&self, secs: u64) -> Instant {
        self.t0 + Duration::from_secs(secs)
    }

    /// The actions, written short: `start`, `stop`, and the reported
    /// states.
    fn on(&mut self, secs: u64, event: Event) -> Vec<String> {
        let mut actions = Vec::new();
        let now = self.at(secs);
        self.check.handle(event, now, &mut actions);
        actions
            .into_iter()
            .map(|a| match a {
                Action::StartWatch => "start".to_owned(),
                Action::StopWatch => "stop".to_owned(),
                Action::Report(SubchannelState::Idle) => "idle".to_owned(),
                Action::Report(SubchannelState::Connecting) => "connecting".to_owned(),
                Action::Report(SubchannelState::Ready) => "ready".to_owned(),
                Action::Report(SubchannelState::TransientFailure(s)) => {
                    format!("failure: {}", s.message())
                }
            })
            .collect()
    }
}

fn ready() -> Event {
    Event::Connectivity(SubchannelState::Ready)
}

#[test]
fn connecting_until_the_first_answer() {
    let mut h = Harness::new();
    assert_eq!(
        h.on(0, Event::Connectivity(SubchannelState::Connecting)),
        ["connecting"]
    );
    // Connected: the watch starts, and it stays connecting.
    assert_eq!(h.on(0, ready()), ["start"]);
    assert_eq!(h.on(0, Event::Status(SERVING)), ["ready"]);
    // Repeats change nothing.
    assert_eq!(h.on(1, Event::Status(SERVING)), Vec::<String>::new());
    assert_eq!(h.on(1, ready()), Vec::<String>::new());
}

#[test]
fn not_serving_is_a_failure() {
    let mut h = Harness::new();
    h.on(0, ready());
    assert_eq!(h.on(0, Event::Status(SERVING)), ["ready"]);
    assert_eq!(
        h.on(1, Event::Status(2)),
        ["failure: health check of \"echo.Echo\": NOT_SERVING"]
    );
    assert_eq!(h.on(2, Event::Status(3)), Vec::<String>::new());
    assert_eq!(h.on(3, Event::Status(SERVING)), ["ready"]);
    assert_eq!(
        h.on(4, Event::Status(0)),
        ["failure: health check of \"echo.Echo\": UNKNOWN"]
    );
}

#[test]
fn unimplemented_turns_checking_off_for_the_connection() {
    let mut h = Harness::new();
    h.on(0, ready());
    let none = Event::Ended(Status::unimplemented(
        "unknown service grpc.health.v1.Health",
    ));
    assert_eq!(h.on(0, none), ["ready"]);
    assert_eq!(h.check.poll_timeout(), None);
    assert_eq!(h.on(100, Event::Timer), Vec::<String>::new());
    // A new connection checks again.
    assert_eq!(
        h.on(200, Event::Connectivity(SubchannelState::Idle)),
        ["idle"]
    );
    assert_eq!(h.on(201, ready()), ["start", "connecting"]);
}

#[test]
fn a_stream_that_answered_reopens_at_once() {
    let mut h = Harness::new();
    h.on(0, ready());
    h.on(0, Event::Status(SERVING));
    // Still ready while it reopens.
    assert_eq!(
        h.on(5, Event::Ended(Status::unavailable("gone"))),
        ["start"]
    );
    assert_eq!(h.on(5, Event::Status(SERVING)), Vec::<String>::new());
}

#[test]
fn a_stream_that_never_answered_backs_off() {
    let mut h = Harness::new();
    h.on(0, ready());
    assert_eq!(
        h.on(0, Event::Ended(Status::internal("boom"))),
        ["failure: health check of \"echo.Echo\" failed: boom"]
    );
    assert_eq!(h.check.poll_timeout(), Some(h.at(1)));
    assert_eq!(h.on(1, Event::Timer), ["start"]);
    assert_eq!(h.check.poll_timeout(), None);
    assert_eq!(
        h.on(1, Event::Ended(Status::internal("boom"))),
        Vec::<String>::new()
    );
    // The wait doubles.
    assert_eq!(h.check.poll_timeout(), Some(h.at(3)));
    assert_eq!(h.on(2, Event::Timer), Vec::<String>::new());
    assert_eq!(h.on(3, Event::Timer), ["start"]);
    assert_eq!(h.on(3, Event::Status(SERVING)), ["ready"]);
}

#[test]
fn losing_the_connection_stops_the_watch() {
    let mut h = Harness::new();
    h.on(0, ready());
    h.on(0, Event::Status(SERVING));
    let lost = SubchannelState::TransientFailure(Status::unavailable("reset"));
    assert_eq!(
        h.on(1, Event::Connectivity(lost)),
        ["stop", "failure: reset"]
    );
    // Late news from the old stream is ignored.
    assert_eq!(h.on(1, Event::Status(2)), Vec::<String>::new());
    assert_eq!(
        h.on(1, Event::Ended(Status::cancelled(""))),
        Vec::<String>::new()
    );
    assert_eq!(h.check.poll_timeout(), None);
    assert_eq!(
        h.on(2, Event::Connectivity(SubchannelState::Connecting)),
        ["connecting"]
    );
    assert_eq!(h.on(3, ready()), ["start"]);
}

#[test]
fn lost_while_backing_off() {
    let mut h = Harness::new();
    h.on(0, ready());
    h.on(0, Event::Ended(Status::internal("boom")));
    assert_eq!(
        h.on(0, Event::Connectivity(SubchannelState::Idle)),
        ["idle"]
    );
    assert_eq!(h.check.poll_timeout(), None);
    assert_eq!(h.on(5, Event::Timer), Vec::<String>::new());
}

#[test]
fn messages_round_trip() {
    assert_eq!(encode_request(""), Bytes::new());
    assert_eq!(
        encode_request("a.B"),
        Bytes::from_static(&[0x0a, 3, b'a', b'.', b'B'])
    );
    assert_eq!(decode_response(Bytes::new()), Ok(0));
    assert_eq!(decode_response(Bytes::from_static(&[0x08, 1])), Ok(1));
    // Unknown fields are skipped.
    let with_extra = Bytes::from_static(&[0x12, 2, 9, 9, 0x08, 2, 0x18, 5, 0x25, 1, 2, 3, 4]);
    assert_eq!(decode_response(with_extra), Ok(2));
    assert!(decode_response(Bytes::from_static(&[0x08])).is_err());
    assert!(decode_response(Bytes::from_static(&[0x12, 5, 1])).is_err());
}

#[test]
fn long_names_and_odd_fields() {
    // A name of 200 bytes: its length takes two varint bytes.
    let name = "s".repeat(200);
    let request = encode_request(&name);
    assert_eq!(&request[..3], &[0x0a, 0xc8, 0x01]);
    assert_eq!(request.len(), 3 + 200);
    // A fixed64 field (wire type 1) is skipped.
    let fixed64 = Bytes::from_static(&[0x21, 1, 2, 3, 4, 5, 6, 7, 8, 0x08, 1]);
    assert_eq!(decode_response(fixed64), Ok(1));
    assert_eq!(
        decode_response(Bytes::from_static(&[0x0b])),
        Err("unknown wire type")
    );
    assert_eq!(
        decode_response(Bytes::from_static(&[0xff; 11])),
        Err("varint too long")
    );
}

#[test]
fn status_names() {
    assert_eq!(status_name(1), "SERVING");
    assert_eq!(status_name(9), "an unknown status");
    assert_eq!(HealthCheck::new("svc", backoff(), 1).service(), "svc");
}
