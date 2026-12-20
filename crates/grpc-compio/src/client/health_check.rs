//! Client-side health checking (gRFC A17) of one subchannel, as a sans-IO
//! state machine; and the two `grpc.health.v1` messages it exchanges.
//!
//! It sits between a subchannel and its channel's load-balancing policy:
//! it takes the subchannel's connectivity, and reports the state the policy
//! should see.
//!
//! - While the subchannel isn't connected, its state passes through.
//! - Once it connects, a `grpc.health.v1.Health/Watch` stream for the
//!   configured service starts on that connection, and the subchannel is
//!   reported `Connecting` until the first answer.
//! - `SERVING` reports it `Ready`; any other status reports it
//!   `TransientFailure`, so the policy sends it no calls.
//! - A stream the server ends with `UNIMPLEMENTED` (no health service)
//!   turns checking off for that connection: the subchannel is `Ready`.
//! - A stream that ends otherwise is opened again: at once if it had
//!   answered (the backoff starts over), after a backoff delay if not,
//!   reporting `TransientFailure` meanwhile.

use crate::util::later;
use std::rc::Rc;
use std::time::Instant;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use super::balance::SubchannelState;
use super::call::{CallOptions, ClientStream};
use super::channel::{head_of, request_head};
use super::endpoint::Endpoint;
use super::owner::backoff::{Backoff, BackoffConfig};
use super::owner::queue::Queue;
use super::transport::ClientTransport;
use crate::metadata::MetadataMap;
use crate::{Code, Status};

/// The longest health answer accepted.
const MAX_ANSWER: usize = 64 * 1024;

/// The health method's path.
pub(crate) const WATCH: &str = "/grpc.health.v1.Health/Watch";

/// What happened, as the subchannel's driver saw it.
#[derive(Debug, Clone)]
pub(crate) enum Event {
    /// The subchannel's connectivity changed.
    Connectivity(SubchannelState),
    /// The Watch stream sent a status (`ServingStatus` on the wire).
    Status(i32),
    /// The Watch stream ended with this status.
    Ended(Status),
    /// The deadline from [`HealthCheck::poll_timeout`] passed.
    Timer,
}

/// What the driver must do.
#[derive(Debug, Clone)]
pub(crate) enum Action {
    /// Open a Watch stream for the service on the subchannel's connection,
    /// and report what it sends and how it ends.
    StartWatch,
    /// Drop the Watch stream (the connection is gone).
    StopWatch,
    /// Tell the policy the subchannel is now in this state.
    Report(SubchannelState),
}

/// `grpc.health.v1.HealthCheckResponse.ServingStatus.SERVING`.
const SERVING: i32 = 1;

pub(crate) struct HealthCheck {
    service: String,
    /// The subchannel's own connectivity.
    connected: bool,
    watching: bool,
    /// The stream answered at least once.
    answered: bool,
    /// The server has no health service: healthy while connected.
    unchecked: bool,
    retry_at: Option<Instant>,
    backoff: Backoff,
    /// What the policy was last told.
    reported: Option<SubchannelState>,
}

impl HealthCheck {
    /// Checks the health of `service` (`""`: the whole server).
    pub(crate) fn new(service: impl Into<String>, backoff: BackoffConfig, seed: u64) -> Self {
        HealthCheck {
            service: service.into(),
            connected: false,
            watching: false,
            answered: false,
            unchecked: false,
            retry_at: None,
            backoff: Backoff::new(backoff, seed),
            reported: None,
        }
    }

    /// The service it checks.
    pub(crate) fn service(&self) -> &str {
        &self.service
    }

    pub(crate) fn handle(&mut self, event: Event, now: Instant, actions: &mut Vec<Action>) {
        match event {
            Event::Connectivity(SubchannelState::Ready) => {
                if self.connected {
                    return;
                }
                self.connected = true;
                self.unchecked = false;
                self.backoff.reset();
                self.start(actions);
                self.report(SubchannelState::Connecting, actions);
            }
            Event::Connectivity(state) => {
                if self.watching {
                    actions.push(Action::StopWatch);
                }
                self.connected = false;
                self.watching = false;
                self.retry_at = None;
                self.report(state, actions);
            }
            Event::Status(status) => {
                if !self.watching {
                    return;
                }
                self.answered = true;
                let state = if status == SERVING {
                    SubchannelState::Ready
                } else {
                    SubchannelState::TransientFailure(Status::unavailable(format!(
                        "health check of {:?}: {}",
                        self.service,
                        status_name(status)
                    )))
                };
                self.report(state, actions);
            }
            Event::Ended(status) => {
                if !self.watching {
                    return;
                }
                self.watching = false;
                if status.code() == Code::Unimplemented {
                    tracing::error!(
                        service = %self.service,
                        "the server has no health service; health checking is off for this connection"
                    );
                    self.unchecked = true;
                    self.report(SubchannelState::Ready, actions);
                } else if self.answered {
                    // It worked for a while: open it again at once.
                    self.backoff.reset();
                    self.start(actions);
                } else {
                    self.retry_at = Some(later(now, self.backoff.next_delay()));
                    let why = Status::unavailable(format!(
                        "health check of {:?} failed: {}",
                        self.service,
                        status.message()
                    ));
                    self.report(SubchannelState::TransientFailure(why), actions);
                }
            }
            Event::Timer => {
                if self.connected
                    && !self.watching
                    && !self.unchecked
                    && self.retry_at.is_some_and(|at| at <= now)
                {
                    self.start(actions);
                }
            }
        }
    }

    /// When the driver must send [`Event::Timer`].
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        if self.connected && !self.watching {
            self.retry_at
        } else {
            None
        }
    }

    fn start(&mut self, actions: &mut Vec<Action>) {
        self.watching = true;
        self.answered = false;
        self.retry_at = None;
        actions.push(Action::StartWatch);
    }

    fn report(&mut self, state: SubchannelState, actions: &mut Vec<Action>) {
        if !same(self.reported.as_ref(), &state) {
            self.reported = Some(state.clone());
            actions.push(Action::Report(state));
        }
    }
}

/// Runs one Watch stream for `service` on `transport`, telling `events`
/// each status it sends and, last, how it ended. Dropping it cancels the
/// stream.
pub(crate) async fn watch(
    transport: Rc<dyn ClientTransport>,
    endpoint: Endpoint,
    service: String,
    events: Rc<Queue<Event>>,
) {
    let ended = run_watch(transport, &endpoint, &service, &events).await;
    events.push(Event::Ended(ended));
}

async fn run_watch(
    transport: Rc<dyn ClientTransport>,
    endpoint: &Endpoint,
    service: &str,
    events: &Queue<Event>,
) -> Status {
    let (uri, headers) = match head_of(endpoint, WATCH, None, MetadataMap::new()) {
        Ok(head) => head,
        Err(status) => return status,
    };
    let stream = match transport.open(request_head(uri, headers)).await {
        Ok(stream) => stream,
        Err(status) => return status,
    };
    let call = ClientStream::new(
        stream,
        CallOptions {
            deadline: None,
            max_message_len: MAX_ANSWER,
            cancel: None,
            retry: None,
            max_request_len: None,
            on_headers: None,
            socket: None,
            header_limits: endpoint.header_limits(),
        },
    );
    // A failed send shows in the response, read next.
    let _ = call.send_message(encode_request(service)).await;
    call.close_send();
    loop {
        match call.message().await {
            Ok(Some(answer)) => match decode_response(answer) {
                Ok(status) => events.push(Event::Status(status)),
                Err(why) => return Status::internal(format!("bad health answer: {why}")),
            },
            Ok(None) => return Status::unavailable("the health stream ended"),
            Err(status) => return status,
        }
    }
}

/// Same state, ignoring the message of a failure.
fn same(old: Option<&SubchannelState>, new: &SubchannelState) -> bool {
    use SubchannelState::*;
    matches!(
        (old, new),
        (Some(Idle), Idle)
            | (Some(Connecting), Connecting)
            | (Some(Ready), Ready)
            | (Some(TransientFailure(_)), TransientFailure(_))
    )
}

fn status_name(status: i32) -> &'static str {
    match status {
        0 => "UNKNOWN",
        1 => "SERVING",
        2 => "NOT_SERVING",
        3 => "SERVICE_UNKNOWN",
        _ => "an unknown status",
    }
}

/// `HealthCheckRequest { service }`.
pub(crate) fn encode_request(service: &str) -> Bytes {
    let mut out = BytesMut::new();
    if !service.is_empty() {
        out.put_u8(0x0a); // field 1, length-delimited
        put_varint(&mut out, service.len() as u64);
        out.put_slice(service.as_bytes());
    }
    out.freeze()
}

/// The `status` of a `HealthCheckResponse`.
pub(crate) fn decode_response(mut buf: Bytes) -> Result<i32, &'static str> {
    let mut status = 0;
    while buf.has_remaining() {
        let key = get_varint(&mut buf)?;
        match (key >> 3, key & 7) {
            (1, 0) => status = get_varint(&mut buf)? as i32,
            (_, 0) => {
                get_varint(&mut buf)?;
            }
            (_, 1) => skip(&mut buf, 8)?,
            (_, 2) => {
                let len = usize::try_from(get_varint(&mut buf)?).map_err(|_| "too long")?;
                skip(&mut buf, len)?;
            }
            (_, 5) => skip(&mut buf, 4)?,
            _ => return Err("unknown wire type"),
        }
    }
    Ok(status)
}

fn put_varint(out: &mut BytesMut, mut v: u64) {
    while v >= 0x80 {
        out.put_u8((v as u8) | 0x80);
        v >>= 7;
    }
    out.put_u8(v as u8);
}

fn get_varint(buf: &mut Bytes) -> Result<u64, &'static str> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        if !buf.has_remaining() {
            return Err("cut short");
        }
        let b = buf.get_u8();
        v |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
    }
    Err("varint too long")
}

fn skip(buf: &mut Bytes, n: usize) -> Result<(), &'static str> {
    if buf.remaining() < n {
        return Err("cut short");
    }
    buf.advance(n);
    Ok(())
}

#[cfg(test)]
mod tests {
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
}
