use std::cell::RefCell;
use std::rc::Rc;
use std::task::Waker;

use http::HeaderName;

use super::*;
use crate::client::{ResponseHead, StreamClosed};
use crate::server::redirect::ReadAhead;
use crate::server::shutdown::Shutdown;
use crate::server::stream::StreamGone;

/// What both fake streams did, in order.
type Log = Rc<RefCell<Vec<String>>>;

/// Whether a side has room for the next piece.
#[derive(Clone, Copy)]
enum Room {
    Yes,
    /// Not the first time it is asked, then yes.
    Later,
    Wait,
    Gone,
}

/// The client's stream, as the forwarding server sees it.
struct Down {
    log: Log,
    data: VecDeque<Result<Bytes, StreamGone>>,
    /// The request ends once `data` is empty.
    ends: bool,
    reset: bool,
    room: Room,
    send_fails: bool,
    ahead: Option<ReadAhead>,
}

impl Down {
    fn new(log: &Log) -> Self {
        Down {
            log: log.clone(),
            data: VecDeque::new(),
            ends: true,
            reset: false,
            room: Room::Yes,
            send_fails: false,
            ahead: None,
        }
    }
}

/// `headers`' gRPC status, and whether they name an owner slot.
fn status_of(headers: &HeaderMap) -> String {
    let code = headers
        .get("grpc-status")
        .map_or("-", |v| v.to_str().unwrap());
    let hint = if headers.contains_key(OWNER_SLOT) {
        " hint"
    } else {
        ""
    };
    format!("status={code}{hint}")
}

impl ServerStream for Down {
    fn poll_data(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        match self.data.pop_front() {
            Some(piece) => Poll::Ready(Some(piece)),
            None if self.ends => Poll::Ready(None),
            None => Poll::Pending,
        }
    }

    fn release_capacity(&mut self, n: usize) {
        self.log.borrow_mut().push(format!("down release {n}"));
    }

    fn poll_reset(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
        if self.reset {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    fn send_headers(&mut self, head: Response<()>, end: bool) -> Result<(), StreamGone> {
        let status = status_of(head.headers());
        self.log
            .borrow_mut()
            .push(format!("down headers end={end} {status}"));
        Ok(())
    }

    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamGone>> {
        match self.room {
            Room::Yes => Poll::Ready(Ok(())),
            Room::Later => {
                self.room = Room::Yes;
                Poll::Pending
            }
            Room::Wait => Poll::Pending,
            Room::Gone => Poll::Ready(Err(StreamGone)),
        }
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        if self.send_fails {
            return Err(StreamGone);
        }
        let n = bytes::Buf::remaining(&chunk);
        self.log.borrow_mut().push(format!("down data {n}"));
        Ok(())
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        let status = status_of(&trailers);
        self.log
            .borrow_mut()
            .push(format!("down trailers {status}"));
        Ok(())
    }

    fn reset(&mut self, _code: u32) {}

    fn take_read_ahead(&mut self) -> Option<ReadAhead> {
        self.ahead.take()
    }
}

/// The target's stream.
struct Up {
    log: Log,
    head: Option<Result<ResponseHead, Status>>,
    data: VecDeque<Result<Bytes, Status>>,
    /// The response body ends once `data` is empty.
    ends: bool,
    /// `None`: the trailers haven't come yet.
    trailers: Option<Option<HeaderMap>>,
    room: Room,
    send_fails: bool,
}

impl Up {
    fn new(log: &Log) -> Self {
        Up {
            log: log.clone(),
            head: None,
            data: VecDeque::new(),
            ends: true,
            trailers: None,
            room: Room::Yes,
            send_fails: false,
        }
    }

    /// Answers with a head, `end_stream` or not, naming an owner slot.
    fn answering(mut self, end_stream: bool) -> Self {
        let mut headers = HeaderMap::new();
        headers.insert(OWNER_SLOT, HeaderValue::from_static("3"));
        if end_stream {
            headers.insert("grpc-status", HeaderValue::from_static("5"));
        }
        self.head = Some(Ok(ResponseHead {
            status: StatusCode::OK,
            headers,
            end_stream,
        }));
        self
    }
}

impl CallStream for Up {
    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        match self.room {
            Room::Yes => Poll::Ready(Ok(())),
            Room::Later => {
                self.room = Room::Yes;
                Poll::Pending
            }
            Room::Wait => Poll::Pending,
            Room::Gone => Poll::Ready(Err(StreamClosed)),
        }
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        if self.send_fails {
            return Err(StreamClosed);
        }
        let n = bytes::Buf::remaining(&chunk);
        self.log.borrow_mut().push(format!("up data {n}"));
        Ok(())
    }

    fn close_send(&mut self) {
        self.log.borrow_mut().push("up close".into());
    }

    fn reset(&mut self, _reset: StreamReset) {
        self.log.borrow_mut().push("up reset".into());
    }

    fn poll_head(
        &mut self,
        _cx: &mut Context<'_>,
        _expired: bool,
    ) -> Poll<Result<ResponseHead, Status>> {
        match self.head.take() {
            Some(head) => Poll::Ready(head),
            None => Poll::Pending,
        }
    }

    fn poll_data(
        &mut self,
        _cx: &mut Context<'_>,
        _expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        match self.data.pop_front() {
            Some(piece) => Poll::Ready(Some(piece)),
            None if self.ends => Poll::Ready(None),
            None => Poll::Pending,
        }
    }

    fn poll_trailers(&mut self, _cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        match self.trailers.take() {
            Some(trailers) => Poll::Ready(trailers),
            None => Poll::Pending,
        }
    }

    fn release_capacity(&mut self, n: usize) {
        self.log.borrow_mut().push(format!("up release {n}"));
    }
}

fn content_type() -> HeaderValue {
    HeaderValue::from_static("application/grpc")
}

/// Polls the relay of `down` and `up` once: whether it finished.
fn poll_once(down: Down, up: Up, stop: &Shutdown) -> bool {
    let relay = Relay::new(down, Box::new(up), content_type());
    let mut run = pin!(relay.run(None, stop.watch()));
    let mut cx = Context::from_waker(Waker::noop());
    run.as_mut().poll(&mut cx).is_ready()
}

fn logged(log: &Log) -> Vec<String> {
    log.borrow().clone()
}

fn ok_trailers() -> HeaderMap {
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    trailers.insert(
        HeaderName::from_static(OWNER_SLOT),
        HeaderValue::from_static("3"),
    );
    trailers
}

/// What was read ahead goes first, the window it still holds given back
/// with its last piece; then the rest of the request; the response comes
/// back without the target's owner-slot hint.
#[test]
fn a_call_goes_through_with_what_was_read_ahead() {
    let log = Log::default();
    let mut down = Down::new(&log);
    down.ahead = Some(ReadAhead {
        read: vec![Bytes::from_static(b"ab"), Bytes::from_static(b"cd")],
        released: 1,
        message: Bytes::new(),
        encoding: None,
        missing: false,
        ended: false,
        authorized: true,
    });
    down.data.push_back(Ok(Bytes::new()));
    down.data.push_back(Ok(Bytes::from_static(b"ef")));
    let mut up = Up::new(&log).answering(false);
    up.data.push_back(Ok(Bytes::new()));
    up.data.push_back(Ok(Bytes::from_static(b"xyz")));
    up.trailers = Some(Some(ok_trailers()));
    assert!(poll_once(down, up, &Shutdown::default()));
    assert_eq!(
        logged(&log),
        [
            "up data 2",
            "down release 0",
            "up data 2",
            "down release 3",
            "up data 2",
            "down release 2",
            "up close",
            "down headers end=false status=-",
            "down data 3",
            "up release 3",
            "down trailers status=0",
        ]
    );
}

/// A request read ahead in full ends the forwarded request at once.
#[test]
fn a_request_read_ahead_in_full_ends_there() {
    let log = Log::default();
    let mut down = Down::new(&log);
    down.ends = false;
    down.ahead = Some(ReadAhead {
        read: vec![Bytes::from_static(b"abc")],
        released: 3,
        message: Bytes::new(),
        encoding: None,
        missing: false,
        ended: true,
        authorized: true,
    });
    let up = Up::new(&log);
    assert!(!poll_once(down, up, &Shutdown::default()));
    assert_eq!(logged(&log), ["up data 3", "down release 0", "up close"]);
}

/// The client going cancels the call at the target, as does a client
/// stream that breaks, and so does a client gone while the target's
/// stream opens.
#[test]
fn the_client_going_cancels_the_call_at_the_target() {
    let log = Log::default();
    let mut down = Down::new(&log);
    down.reset = true;
    assert!(poll_once(down, Up::new(&log), &Shutdown::default()));
    assert_eq!(logged(&log), ["up reset"]);

    let log = Log::default();
    let mut down = Down::new(&log);
    down.data.push_back(Err(StreamGone));
    assert!(poll_once(down, Up::new(&log), &Shutdown::default()));
    assert_eq!(logged(&log), ["up reset"]);

    let mut down = Down::new(&log);
    down.reset = true;
    let stop = Shutdown::default();
    let watch = stop.watch();
    let mut opening = pin!(until_gone(&mut down, &watch, std::future::pending::<()>()));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(opening.as_mut().poll(&mut cx), Poll::Ready(None));
}

/// A server shutting down ends the call `UNAVAILABLE` and cancels it at
/// the target.
#[test]
fn a_shutdown_ends_the_call() {
    let log = Log::default();
    let stop = Shutdown::default();
    stop.fire();
    assert!(poll_once(Down::new(&log), Up::new(&log), &stop));
    assert_eq!(
        logged(&log),
        ["up reset", "down headers end=true status=14"]
    );
}

/// A target that takes no more of the request still answers.
#[test]
fn a_target_that_takes_no_more_still_answers() {
    for (room, send_fails) in [(Room::Gone, false), (Room::Yes, true)] {
        let log = Log::default();
        let mut down = Down::new(&log);
        down.ends = false;
        down.data.push_back(Ok(Bytes::from_static(b"ab")));
        let mut up = Up::new(&log).answering(true);
        (up.room, up.send_fails) = (room, send_fails);
        assert!(poll_once(down, up, &Shutdown::default()));
        let release = if send_fails {
            vec!["down release 2"]
        } else {
            vec![]
        };
        let mut expected: Vec<&str> = release;
        expected.push("down headers end=true status=5");
        assert_eq!(logged(&log), expected);
    }
}

/// A target that breaks off, before its head or mid-body, fails the call
/// `UNAVAILABLE`; one whose response ends without trailers, `INTERNAL`.
#[test]
fn a_target_that_breaks_off_fails_the_call() {
    let log = Log::default();
    let mut up = Up::new(&log);
    up.head = Some(Err(Status::cancelled("reset by the target")));
    assert!(poll_once(Down::new(&log), up, &Shutdown::default()));
    assert_eq!(
        logged(&log),
        ["up close", "down headers end=true status=14"]
    );

    let log = Log::default();
    let mut up = Up::new(&log).answering(false);
    up.data
        .push_back(Err(Status::cancelled("reset by the target")));
    assert!(poll_once(Down::new(&log), up, &Shutdown::default()));
    assert_eq!(
        logged(&log),
        [
            "up close",
            "down headers end=false status=-",
            "down trailers status=14"
        ]
    );

    let log = Log::default();
    let mut up = Up::new(&log).answering(false);
    up.trailers = Some(None);
    assert!(poll_once(Down::new(&log), up, &Shutdown::default()));
    assert_eq!(
        logged(&log),
        [
            "up close",
            "down headers end=false status=-",
            "down trailers status=13"
        ]
    );
}

/// The response waits for the client's room and for the target's
/// trailers; a client that can't take it cancels the call at the target.
#[test]
fn the_response_waits_for_room_and_trailers() {
    let log = Log::default();
    let up = Up::new(&log).answering(false);
    assert!(!poll_once(Down::new(&log), up, &Shutdown::default()));
    assert_eq!(
        logged(&log),
        ["up close", "down headers end=false status=-"]
    );

    for room in [Room::Wait, Room::Gone] {
        let log = Log::default();
        let mut down = Down::new(&log);
        down.room = room;
        let mut up = Up::new(&log).answering(false);
        up.data.push_back(Ok(Bytes::from_static(b"x")));
        let finished = poll_once(down, up, &Shutdown::default());
        let mut expected = vec!["up close", "down headers end=false status=-"];
        if matches!(room, Room::Gone) {
            expected.push("up reset");
        }
        assert_eq!(finished, matches!(room, Room::Gone));
        assert_eq!(logged(&log), expected);
    }

    let log = Log::default();
    let mut down = Down::new(&log);
    down.send_fails = true;
    let mut up = Up::new(&log).answering(false);
    up.data.push_back(Ok(Bytes::from_static(b"x")));
    assert!(poll_once(down, up, &Shutdown::default()));
    assert_eq!(
        logged(&log),
        ["up close", "down headers end=false status=-", "up reset"]
    );
}

/// A piece one side has no room for waits in the relay, whole, and goes on
/// before the next one once there is room; the window it holds is given back
/// only then.
#[test]
fn a_piece_waits_for_room_and_goes_on() {
    let log = Log::default();
    let mut down = Down::new(&log);
    down.data.push_back(Ok(Bytes::from_static(b"ab")));
    down.room = Room::Later;
    let mut up = Up::new(&log).answering(false);
    up.room = Room::Later;
    up.data.push_back(Ok(Bytes::from_static(b"cde")));
    up.data.push_back(Ok(Bytes::from_static(b"f")));
    up.trailers = Some(Some(ok_trailers()));
    let stop = Shutdown::default();
    let relay = Relay::new(down, Box::new(up), content_type());
    let mut run = pin!(relay.run(None, stop.watch()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(logged(&log), ["down headers end=false status=-"]);
    assert!(run.as_mut().poll(&mut cx).is_ready());
    assert_eq!(
        logged(&log)[1..],
        [
            "up data 2",
            "down release 2",
            "up close",
            "down data 3",
            "up release 3",
            "down data 1",
            "up release 1",
            "down trailers status=0",
        ]
    );
}

/// A deadline that passes ends the call `DEADLINE_EXCEEDED` and cancels it
/// at the target.
#[test]
fn a_deadline_that_passes_ends_the_call() {
    crate::rt::test(|| async {
        let log = Log::default();
        let relay = Relay::new(Down::new(&log), Box::new(Up::new(&log)), content_type());
        let stop = Shutdown::default();
        relay.run(Some(rt::now()), stop.watch()).await;
        assert_eq!(logged(&log), ["up reset", "down headers end=true status=4"]);
    });
}
