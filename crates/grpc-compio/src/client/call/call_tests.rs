//! Calls on scripted streams: the test decides what each stream (each
//! attempt) answers and when, so every branch of a call, and of its retries
//! and hedged attempts, runs the same way on every seed.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Waker;

use bytes::{Buf, BufMut, BytesMut};
use http::header::CONTENT_TYPE;
use http::{HeaderValue, Uri};

use super::*;
use crate::client::attempts::Policy;
use crate::client::balance::policies::{LOCALITY_LABEL, OptionalLabels};
use crate::client::replay::{BufferPool, ReplayBuffer};
use crate::client::service_config::ServiceConfig;
use crate::client::transport::{ClientTransport, Head, Labeled, Peer, StreamClosed};
use crate::client::{GrpcService, RetryStats};
use crate::codec::Chunk;
use crate::service::CallType;

// A scripted stream.

/// Whether a stream takes more request bytes.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Capacity {
    #[default]
    Ready,
    Closed,
}

/// One stream's side of the wire: what it answers, set by the test, and
/// what it was sent.
#[derive(Default)]
struct Wire {
    head: Option<Result<Head, Status>>,
    body: VecDeque<Bytes>,
    body_ends: bool,
    /// `Some` once the trailers are there (`Some(None)`: none came).
    trailers: Option<Option<HeaderMap>>,
    capacity: Capacity,
    send_fails: bool,
    refused: bool,
    head_polls: usize,
    /// Every request chunk, as sent.
    sent: Vec<Bytes>,
    ended: bool,
    resets: Vec<Reset>,
    released: usize,
    waker: Option<Waker>,
}

/// The test's handle on a scripted stream.
#[derive(Clone, Default)]
struct Fake(Rc<RefCell<Wire>>);

impl Fake {
    fn stream(&self) -> Box<dyn CallStream> {
        Box::new(FakeStream(self.clone()))
    }

    /// Changes the script and wakes whoever waits on the stream.
    fn set(&self, f: impl FnOnce(&mut Wire)) {
        let waker = {
            let mut wire = self.0.borrow_mut();
            f(&mut wire);
            wire.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Answers with response headers.
    fn answer(&self) {
        self.set(|w| w.head = Some(Ok(head(false, HeaderMap::new()))));
    }

    /// Answers with headers, `messages` in one piece of data, and trailers
    /// with `code`.
    fn respond(&self, messages: &[&[u8]], code: Code) {
        let mut body = BytesMut::new();
        for message in messages {
            body.extend_from_slice(&frame(message));
        }
        self.set(|w| {
            w.head = Some(Ok(head(false, HeaderMap::new())));
            w.body.push_back(body.freeze());
            w.body_ends = true;
            w.trailers = Some(Some(status_headers(code)));
        });
    }

    /// Answers Trailers-Only with `code`.
    fn trailers_only(&self, code: Code) {
        self.set(|w| w.head = Some(Ok(head(true, status_headers(code)))));
    }

    /// Fails the stream before a head.
    fn fail(&self, status: Status) {
        self.set(|w| w.head = Some(Err(status)));
    }

    /// The request messages it was sent, without their prefixes.
    fn messages(&self) -> Vec<Bytes> {
        let mut all = BytesMut::new();
        for chunk in &self.0.borrow().sent {
            all.extend_from_slice(chunk);
        }
        let mut all = all.freeze();
        let mut messages = Vec::new();
        while all.len() >= 5 {
            let len = u32::from_be_bytes([all[1], all[2], all[3], all[4]]) as usize;
            all.advance(5);
            messages.push(all.split_to(len));
        }
        messages
    }

    fn chunks(&self) -> Vec<Bytes> {
        self.0.borrow().sent.clone()
    }

    fn ended(&self) -> bool {
        self.0.borrow().ended
    }

    fn resets(&self) -> Vec<Reset> {
        self.0.borrow().resets.clone()
    }

    fn head_polls(&self) -> usize {
        self.0.borrow().head_polls
    }
}

struct FakeStream(Fake);

impl FakeStream {
    fn pending<T>(&self, cx: &Context<'_>) -> Poll<T> {
        self.0.0.borrow_mut().waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl CallStream for FakeStream {
    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        match self.0.0.borrow().capacity {
            Capacity::Ready => Poll::Ready(Ok(())),
            Capacity::Closed => Poll::Ready(Err(StreamClosed)),
        }
    }

    fn send_data(&mut self, mut chunk: Chunk) -> Result<(), StreamClosed> {
        let mut wire = self.0.0.borrow_mut();
        if wire.send_fails {
            return Err(StreamClosed);
        }
        let bytes = chunk.copy_to_bytes(chunk.remaining());
        wire.sent.push(bytes);
        Ok(())
    }

    fn close_send(&mut self) {
        self.0.0.borrow_mut().ended = true;
    }

    fn reset(&mut self, reset: Reset) {
        self.0.0.borrow_mut().resets.push(reset);
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, _expired: bool) -> Poll<Result<Head, Status>> {
        let head = {
            let mut wire = self.0.0.borrow_mut();
            wire.head_polls += 1;
            wire.head.take()
        };
        match head {
            Some(head) => Poll::Ready(head),
            None => self.pending(cx),
        }
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        _expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        let (data, ends) = {
            let mut wire = self.0.0.borrow_mut();
            (wire.body.pop_front(), wire.body_ends)
        };
        match data {
            Some(data) => Poll::Ready(Some(Ok(data))),
            None if ends => Poll::Ready(None),
            None => self.pending(cx),
        }
    }

    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        let trailers = self.0.0.borrow_mut().trailers.take();
        match trailers {
            Some(trailers) => Poll::Ready(trailers),
            None => self.pending(cx),
        }
    }

    fn release_capacity(&mut self, n: usize) {
        self.0.0.borrow_mut().released += n;
    }

    fn refused(&self) -> bool {
        self.0.0.borrow().refused
    }
}

fn head(end_stream: bool, mut headers: HeaderMap) -> Head {
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    Head {
        status: StatusCode::OK,
        headers,
        end_stream,
    }
}

fn status_headers(code: Code) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("grpc-status", HeaderValue::from(i32::from(code)));
    headers
}

/// `message` after its gRPC prefix.
fn frame(message: &[u8]) -> Bytes {
    let mut framed = BytesMut::new();
    framed.put_u8(0);
    framed.put_u32(message.len() as u32);
    framed.extend_from_slice(message);
    framed.freeze()
}

fn options() -> CallOptions {
    CallOptions {
        deadline: None,
        max_message_len: 1 << 20,
        cancel: None,
        retry: None,
        max_request_len: None,
        on_headers: None,
        socket: None,
        header_limits: HeaderLimits::default(),
    }
}

/// A call on `fake`, with no retries.
fn call_on(fake: &Fake) -> ClientStream {
    ClientStream::new(fake.stream(), options())
}

// What a call reports.

/// What the taps and hooks of a call saw, in order.
#[derive(Clone, Default)]
struct Seen(Rc<RefCell<Vec<String>>>);

impl Seen {
    fn push(&self, event: String) {
        self.0.borrow_mut().push(event);
    }

    fn all(&self) -> Vec<String> {
        self.0.borrow().clone()
    }

    fn has(&self, event: &str) -> bool {
        self.0.borrow().iter().any(|e| e == event)
    }
}

/// A tap that records the events it cares about.
struct Recorder(Seen);

impl Tap for Recorder {
    fn on_message_queued(&self, message: &[u8]) {
        self.0.push(format!("queued {}", message.len()));
    }

    fn on_message_sent(&self, size: usize) {
        self.0.push(format!("sent {size}"));
    }

    fn on_trailers(&self, _trailers: &MetadataMap) {
        self.0.push("trailers".into());
    }

    fn on_optional_label(&self, key: &str, value: &str) {
        self.0.push(format!("label {key} {value}"));
    }

    fn on_attempt_end(&self, status: &Status, transparent_retry: bool) {
        self.0.push(format!(
            "attempt {:?} transparent {transparent_retry}",
            status.code()
        ));
    }

    fn on_cancel(&self) {
        self.0.push("cancel".into());
    }

    fn on_end(&self, status: &Status, _retry_stats: RetryStats) {
        self.0.push(format!("end {:?}", status.code()));
    }
}

/// A hook that records requests and the end, and may change the end to
/// `OK` or panic on response headers.
struct Hook {
    seen: Seen,
    end_ok: bool,
    panic_on_headers: bool,
}

impl Hook {
    fn new(seen: &Seen) -> Self {
        Hook {
            seen: seen.clone(),
            end_ok: false,
            panic_on_headers: false,
        }
    }
}

impl crate::service::CallHook for Hook {
    fn on_request(&self, message: Bytes) -> Result<Bytes, Status> {
        self.seen.push(format!("hook request {}", message.len()));
        Ok(message)
    }

    fn on_response_headers(&self, _metadata: &mut MetadataMap) {
        assert!(!self.panic_on_headers, "the hook panics on headers");
    }

    fn on_end(&self, status: &mut Status) {
        self.seen.push(format!("hook end {:?}", status.code()));
        if self.end_ok {
            *status = Status::new(Code::Ok, "");
        }
    }
}

// One stream.

/// A call's debug form names its deadline and status.
#[test]
fn debug_shows_the_deadline_and_status() {
    let call = call_on(&Fake::default());
    let text = format!("{call:?}");
    assert!(text.starts_with("ClientStream"), "{text}");
    assert!(text.contains("deadline: None"), "{text}");
    assert!(text.contains("status: None"), "{text}");
}

/// A trace handed to a call that has ended records the end at once.
#[test]
fn a_trace_given_after_the_end_records_it_at_once() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.trailers_only(Code::Ok);
        call.headers().await.unwrap();
        call.trace(CallTrace::client("/test.Svc/Call", CallType::Unary));
        assert!(call.trailers().is_some());
    });
}

/// A message already compressed goes out with the compressed flag, past
/// the call's hooks, and counts on the socket; within the request limit.
#[test]
fn a_compressed_message_goes_out_flagged_past_the_hooks() {
    rt::test(|| async {
        let fake = Fake::default();
        let socket = Rc::new(SocketCounters::default());
        let mut options = options();
        options.socket = Some(socket.clone());
        options.max_request_len = Some(64);
        let call = ClientStream::new(fake.stream(), options);
        let seen = Seen::default();
        call.hook(Hook::new(&seen));
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.send_compressed_message(Bytes::from_static(b"zz"))
            .await
            .unwrap();
        assert_eq!(
            fake.chunks(),
            [Bytes::from_static(&[1, 0, 0, 0, 2, b'z', b'z'])]
        );
        // No hook and no tap sees its plain bytes: they are never known.
        assert_eq!(seen.all(), ["sent 2"]);
        fake.respond(&[b"r"], Code::Ok);
        assert_eq!(call.message().await.unwrap().unwrap(), "r");
        let stats = socket.stats();
        assert_eq!((stats.messages_sent, stats.messages_received), (1, 1));
    });
}

/// A send after the request ended fails UNAVAILABLE.
#[test]
fn a_send_after_the_request_ended_fails_unavailable() {
    rt::test(|| async {
        let call = call_on(&Fake::default());
        call.close_send();
        let err = call
            .send_message(Bytes::from_static(b"x"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(err.message(), "the call can't send any more");
    });
}

/// So does a compressed one.
#[test]
fn a_compressed_send_after_the_request_ended_fails_unavailable() {
    rt::test(|| async {
        let call = call_on(&Fake::default());
        call.close_send();
        let err = call
            .send_compressed_message(Bytes::from_static(b"x"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

/// A send on a call that failed fails with the call's status; aborting it
/// again changes nothing.
#[test]
fn a_send_on_a_failed_call_fails_with_its_status() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        let ended = call.abort(Status::internal("broken"));
        assert_eq!(ended.message(), "broken");
        let again = call.abort(Status::internal("again"));
        assert_eq!(again.message(), "broken", "the first end stays");
        assert_eq!(fake.resets(), [Reset::Cancel], "reset once");
        let err = call
            .send_message(Bytes::from_static(b"x"))
            .await
            .unwrap_err();
        assert_eq!((err.code(), err.message()), (Code::Internal, "broken"));
    });
}

/// Aborting a call that ended OK returns the abort's own status.
#[test]
fn aborting_a_call_that_ended_ok_returns_the_abort() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.trailers_only(Code::Ok);
        call.headers().await.unwrap();
        let err = call.abort(Status::internal("could not decode"));
        assert_eq!(err.message(), "could not decode");
    });
}

/// The bytes buffered and the end of the stream follow what was read, for
/// the call and for its response source.
#[test]
fn buffered_bytes_and_the_end_follow_reading() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = Rc::new(call_on(&fake));
        fake.respond(&[b"one", b"two"], Code::Ok);
        call.headers().await.unwrap();
        assert_eq!(call.message().await.unwrap().unwrap(), "one");
        assert_eq!(call.buffered_bytes(), 8, "the second message, framed");
        assert!(!call.is_end_stream());
        let mut source = ResponseSource {
            stream: call.clone(),
            sender: None,
            deadline_timer: None,
        };
        assert_eq!(source.buffered(), 8);
        let two = poll_fn(|cx| source.poll_message(cx)).await.unwrap();
        assert_eq!(two.unwrap(), "two");
        assert!(
            poll_fn(|cx| source.poll_message(cx))
                .await
                .unwrap()
                .is_none()
        );
        assert!(source.is_end_stream());
        let trailers = poll_fn(|cx| source.poll_trailers(cx)).await.unwrap();
        assert!(trailers.is_some());
        // Every byte read went back to the server's window.
        assert_eq!(fake.0.borrow().released, 16);
    });
}

/// The trailers of a streaming call that failed are its error.
#[test]
fn the_trailers_of_a_failed_stream_are_its_error() {
    rt::test(|| async {
        let fake = Fake::default();
        let mut source = ResponseSource {
            stream: Rc::new(call_on(&fake)),
            sender: None,
            deadline_timer: None,
        };
        fake.respond(&[], Code::Internal);
        let err = poll_fn(|cx| source.poll_message(cx)).await.unwrap_err();
        assert_eq!(err.code(), Code::Internal);
        let err = poll_fn(|cx| source.poll_trailers(cx)).await.unwrap_err();
        assert_eq!(err.code(), Code::Internal);
    });
}

/// A call whose handle was cancelled fails CANCELLED when polled, and its
/// taps hear the cancel.
#[test]
fn a_cancelled_call_fails_cancelled_when_polled() {
    rt::test(|| async {
        let handle = CancellationHandle::default();
        let mut options = options();
        options.cancel = Some(handle.clone());
        let fake = Fake::default();
        let call = ClientStream::new(fake.stream(), options);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        handle.cancel();
        let err = poll_fn(|cx| call.poll_message(cx)).await.unwrap_err();
        assert_eq!(err.code(), Code::Cancelled);
        assert_eq!(seen.all(), ["cancel", "end Cancelled"]);
        assert_eq!(fake.resets(), [Reset::Cancel]);
    });
}

/// Cancelling a call that has ended changes nothing: no cancel is heard,
/// and the call keeps its status.
#[test]
fn a_cancel_after_the_end_keeps_the_status() {
    rt::test(|| async {
        let handle = CancellationHandle::default();
        let mut options = options();
        options.cancel = Some(handle.clone());
        let fake = Fake::default();
        let call = ClientStream::new(fake.stream(), options);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        fake.trailers_only(Code::Ok);
        call.headers().await.unwrap();
        handle.cancel();
        let status = call.message().await.unwrap_err();
        assert_eq!(status.code(), Code::Ok, "the call's own status");
        assert!(!seen.has("cancel"));
        // Only the end of the response stopped the request; the cancel sent nothing.
        assert_eq!(fake.resets(), [Reset::NoError]);
    });
}

/// A response that must hold one message fails INTERNAL with none or with
/// two.
#[test]
fn a_single_response_needs_exactly_one_message() {
    rt::test(|| async {
        let cases: [(&[&[u8]], &str); 2] = [
            (
                &[],
                "received no response message for a call that expects one",
            ),
            (
                &[b"a", b"b"],
                "received more than one response message for a call that expects one",
            ),
        ];
        for (messages, error) in cases {
            let fake = Fake::default();
            let call = call_on(&fake);
            fake.respond(messages, Code::Ok);
            let err = call.single_message_with(Ok).await.unwrap_err();
            assert_eq!((err.code(), err.message()), (Code::Internal, error));
        }
    });
}

/// Hooks, taps and end callbacks added after the end see only the end, at
/// once.
#[test]
fn what_is_added_after_the_end_sees_only_the_end() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.trailers_only(Code::Ok);
        call.headers().await.unwrap();
        let seen = Seen::default();
        let ended = seen.clone();
        call.on_end_with_trailers(move |status, trailers| {
            ended.push(format!("on_end {:?} {}", status.code(), trailers.is_some()));
        });
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.hook(Hook::new(&seen));
        assert_eq!(seen.all(), ["on_end Ok true", "end Ok", "hook end Ok"]);
    });
}

/// A stream the server cancelled once the deadline had passed ends the
/// call DEADLINE_EXCEEDED.
#[test]
fn a_cancel_past_the_deadline_is_deadline_exceeded() {
    rt::test(|| async {
        let fake = Fake::default();
        let mut options = options();
        options.deadline = Some(rt::now());
        let call = ClientStream::new(fake.stream(), options);
        fake.fail(Status::cancelled("reset by the server"));
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
    });
}

/// Asked again after a call ended OK, the headers are empty.
#[test]
fn headers_again_after_an_ok_end_are_empty() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.trailers_only(Code::Ok);
        assert!(call.headers().await.unwrap().get("grpc-status").is_some());
        assert!(call.headers().await.unwrap().is_empty());
    });
}

/// A hook that panics on the response headers fails the call.
#[test]
fn a_panicking_response_headers_hook_fails_the_call() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        let seen = Seen::default();
        let mut hook = Hook::new(&seen);
        hook.panic_on_headers = true;
        call.hook(hook);
        fake.answer();
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.code(), Code::Unknown);
        assert_eq!(fake.resets(), [Reset::Cancel]);
    });
}

/// A response that ends inside a message fails INTERNAL and resets the
/// stream as a protocol error.
#[test]
fn a_response_that_ends_inside_a_message_is_internal() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        fake.set(|w| {
            w.head = Some(Ok(head(false, HeaderMap::new())));
            w.body.push_back(frame(b"hello").slice(..6));
            w.body_ends = true;
        });
        let err = call.message().await.unwrap_err();
        assert_eq!(
            (err.code(), err.message()),
            (
                Code::Internal,
                "the response ended in the middle of a message"
            )
        );
        assert_eq!(fake.resets(), [Reset::ProtocolError]);
    });
}

/// A response that ends with no trailers is UNKNOWN, and no tap hears of
/// trailers.
#[test]
fn a_response_without_trailers_is_unknown() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        fake.set(|w| {
            w.head = Some(Ok(head(false, HeaderMap::new())));
            w.body_ends = true;
            w.trailers = Some(None);
        });
        let err = call.message().await.unwrap_err();
        assert_eq!(
            (err.code(), err.message()),
            (Code::Unknown, "the response ended without a grpc-status")
        );
        assert_eq!(seen.all(), ["end Unknown"]);
    });
}

/// A request queued as several pieces ends on the last one.
#[test]
fn a_request_of_several_pieces_ends_on_the_last() {
    rt::test(|| async {
        let fake = Fake::default();
        let call = call_on(&fake);
        let big = Bytes::from(vec![7u8; 5000]);
        for _ in 0..2 {
            call.queue_message(ToSend::Plain(big.clone()))
                .await
                .unwrap();
        }
        call.close_send();
        assert_eq!(fake.chunks().len(), 2);
        assert_eq!(fake.messages(), [big.clone(), big]);
        assert!(fake.ended());
    });
}

/// A request whose end can't be sent stops there: later sends fail.
#[test]
fn a_request_whose_end_cannot_go_out_stops() {
    rt::test(|| async {
        let fake = Fake::default();
        fake.set(|w| w.send_fails = true);
        let call = call_on(&fake);
        call.queue_message(ToSend::Plain(Bytes::from_static(b"x")))
            .await
            .unwrap();
        call.close_send();
        assert!(!fake.ended());
        let err = call
            .send_message(Bytes::from_static(b"y"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

// The transport boundary's defaults and forwarding.

/// Optional labels naming `locality`, as a pick sets them.
fn locality(name: &str) -> OptionalLabels {
    let mut labels = OptionalLabels::default();
    labels.set(LOCALITY_LABEL, Rc::from(name));
    labels
}

/// A stream whose pick named labels passes everything else to the stream it
/// wraps.
#[test]
fn a_labeled_stream_forwards_to_its_stream() {
    let fake = Fake::default();
    let mut located = Labeled::wrap(fake.stream(), locality("zone-a"), None);
    assert_eq!(
        located.labels().and_then(|l| l.get(LOCALITY_LABEL)),
        Some("zone-a")
    );
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(
        located.poll_capacity(&mut cx, 1),
        Poll::Ready(Ok(()))
    ));
    located
        .send_data(Chunk::raw(Bytes::from_static(b"a")))
        .unwrap();
    located
        .send_last_data(Chunk::raw(Bytes::from_static(b"b")))
        .unwrap();
    located.close_send();
    assert_eq!(fake.chunks(), ["a", "b"]);
    assert!(fake.ended());
    located.reset(Reset::NoError);
    assert_eq!(fake.resets(), [Reset::NoError]);
    assert!(located.poll_head(&mut cx, false).is_pending());
    fake.respond(&[b"m"], Code::Ok);
    assert!(matches!(
        located.poll_head(&mut cx, false),
        Poll::Ready(Ok(_))
    ));
    assert!(matches!(
        located.poll_data(&mut cx, false),
        Poll::Ready(Some(Ok(_)))
    ));
    assert!(matches!(
        located.poll_data(&mut cx, false),
        Poll::Ready(None)
    ));
    assert!(matches!(
        located.poll_trailers(&mut cx),
        Poll::Ready(Some(_))
    ));
    located.release_capacity(6);
    assert_eq!(fake.0.borrow().released, 6);
    fake.set(|w| w.refused = true);
    assert!(located.refused());
    // What the scripted stream doesn't say, the defaults answer.
    assert!(located.closed().is_none());
    assert!(located.peer().addr.is_none());
    assert!(located.target().is_none());
    // Without labels, the stream is not wrapped.
    assert!(
        Labeled::wrap(fake.stream(), OptionalLabels::default(), None)
            .labels()
            .is_none()
    );
}

/// A connection that says nothing more than it must.
struct Bare(Cell<bool>);

impl ClientTransport for Bare {
    fn is_ended(&self) -> bool {
        false
    }

    fn poll_ended(&self, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Pending
    }

    fn open(self: Rc<Self>, _head: Request<()>) -> OpenFuture {
        Box::pin(async { Err(Status::unimplemented("bare")) })
    }

    fn load(&self) -> usize {
        0
    }

    fn close(&self) {
        self.0.set(true);
    }
}

/// A transport's optional answers default to knowing nothing, and closing
/// with a status closes it.
#[test]
fn a_transport_defaults_to_knowing_nothing() {
    let bare = Bare(Cell::new(false));
    let Peer { addr, .. } = bare.peer();
    assert!(addr.is_none());
    assert_eq!(bare.stream_limit(), None);
    assert_eq!(bare.last_read(), None);
    assert!(!bare.send_ping());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(bare.poll_pong(&mut cx).is_pending());
    assert!(!bare.too_many_pings());
    assert_eq!(bare.goaway_code(), None);
    bare.close_with(Status::unavailable("going away"));
    assert!(bare.0.get());
}

/// A tap with no hooks of its own ignores every event.
#[test]
fn a_tap_ignores_events_by_default() {
    struct Silent;
    impl Tap for Silent {}
    let tap = Silent;
    let status = Status::unavailable("gone");
    tap.on_message_queued(b"m");
    tap.on_message_sent(1);
    tap.on_half_close();
    tap.on_headers(&MetadataMap::new());
    tap.on_message_received(b"m", 6);
    tap.on_trailers(&MetadataMap::new());
    tap.on_optional_label(LOCALITY_LABEL, "zone");
    tap.on_attempt_end(&status, false);
    tap.on_cancel();
    tap.on_end(&status, RetryStats::default());
}

// Calls through `Grpc`, on a service that hands out scripted calls.

#[derive(Clone)]
struct Scripted {
    fake: Fake,
    /// The call's end is made OK by a hook.
    end_ok: bool,
}

impl GrpcService for Scripted {
    async fn call(
        &self,
        _path: &str,
        _request: crate::Request<()>,
        _max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let call = call_on(&self.fake);
        if self.end_ok {
            let mut hook = Hook::new(&Seen::default());
            hook.end_ok = true;
            call.hook(hook);
        }
        Ok(call)
    }
}

type Codec = crate::codec::ProstCodec<(), ()>;

/// A unary response with no trailers that a hook ended OK has no trailing
/// metadata.
#[test]
fn a_unary_response_without_trailers_has_none() {
    rt::test(|| async {
        let fake = Fake::default();
        fake.set(|w| {
            w.head = Some(Ok(head(false, HeaderMap::new())));
            w.body.push_back(frame(b""));
            w.body_ends = true;
            w.trailers = Some(None);
        });
        let client = crate::client::Grpc::new(Scripted {
            fake: fake.clone(),
            end_ok: true,
        });
        let response = client
            .unary(crate::Request::new(()), "/test.Svc/Call", Codec::default())
            .await
            .unwrap();
        assert!(response.trailers().is_none());
        assert!(response.metadata().get("grpc-status").is_none());
    });
}

/// A client-streaming request stops once a flush finds the stream gone,
/// and the call still gets its response.
#[test]
fn a_request_stream_stops_when_a_flush_fails() {
    rt::test(|| async {
        use futures_util::StreamExt;

        let fake = Fake::default();
        fake.set(|w| w.capacity = Capacity::Closed);
        let client = crate::client::Grpc::new(Scripted {
            fake: fake.clone(),
            end_ok: false,
        });
        // One message, then one that never comes.
        let messages = futures_util::stream::iter([()]).chain(futures_util::stream::pending());
        fake.respond(&[b""], Code::Ok);
        let response = client
            .client_streaming(
                crate::Request::new(messages),
                "/test.Svc/Call",
                Codec::default(),
            )
            .await;
        assert!(response.is_ok());
        assert!(fake.chunks().is_empty(), "nothing could go out");
    });
}

// Attempts: retries and hedging, each attempt answering when the test says.

const PATH: &str = "/test.Svc/Call";

fn policy(json: &str) -> Policy {
    let config =
        format!(r#"{{"methodConfig": [{{"name": [{{"service": "test.Svc"}}], {json}}}]}}"#)
            .parse::<ServiceConfig>()
            .unwrap();
    let method = config.method_config(PATH).unwrap();
    match (method.retry_policy(), method.hedging_policy()) {
        (Some(retry), _) => Policy::Retry(retry.clone()),
        (_, Some(hedging)) => Policy::Hedging(hedging.clone()),
        _ => unreachable!("a policy"),
    }
}

/// Retries UNAVAILABLE after at most 10 ms.
fn retry(max_attempts: u32) -> Policy {
    policy(&format!(
        r#""retryPolicy": {{"maxAttempts": {max_attempts}, "initialBackoff": "0.01s",
            "maxBackoff": "0.01s", "backoffMultiplier": 1,
            "retryableStatusCodes": ["UNAVAILABLE"]}}"#
    ))
}

/// A hedged attempt every 10 ms.
fn hedging(max_attempts: u32) -> Policy {
    policy(&format!(
        r#""hedgingPolicy": {{"maxAttempts": {max_attempts}, "hedgingDelay": "0.01s",
            "nonFatalStatusCodes": ["UNAVAILABLE"]}}"#
    ))
}

/// An opening the test answers.
#[derive(Default)]
struct Slot {
    result: RefCell<Option<Result<Box<dyn CallStream>, Status>>>,
    waker: RefCell<Option<Waker>>,
}

#[derive(Default)]
struct Opens {
    heads: Vec<HeaderMap>,
    /// What the next openings give at once, in order.
    ready: VecDeque<Result<Box<dyn CallStream>, Status>>,
    /// Openings waiting for the test, oldest first.
    waiting: VecDeque<Rc<Slot>>,
}

/// Opens the call's other attempts as the test says.
#[derive(Clone, Default)]
struct Reopener(Rc<RefCell<Opens>>);

impl Reopen for Reopener {
    fn reopen(&self, head: Request<()>) -> OpenFuture {
        let slot = Rc::new(Slot::default());
        let mut opens = self.0.borrow_mut();
        opens.heads.push(head.headers().clone());
        match opens.ready.pop_front() {
            Some(result) => *slot.result.borrow_mut() = Some(result),
            None => opens.waiting.push_back(slot.clone()),
        }
        Box::pin(poll_fn(move |cx| match slot.result.borrow_mut().take() {
            Some(result) => Poll::Ready(result),
            None => {
                *slot.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        }))
    }
}

impl Reopener {
    /// The next opening gives `result` at once.
    fn then(&self, result: Result<Box<dyn CallStream>, Status>) {
        self.0.borrow_mut().ready.push_back(result);
    }

    /// The oldest opening still waiting gives `result`.
    fn open_waiting(&self, result: Result<Box<dyn CallStream>, Status>) {
        let slot = self.0.borrow_mut().waiting.pop_front().expect("waiting");
        *slot.result.borrow_mut() = Some(result);
        if let Some(waker) = slot.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    fn opened(&self) -> usize {
        self.0.borrow().heads.len()
    }

    /// The `grpc-previous-rpc-attempts` of each opening.
    fn previous(&self) -> Vec<String> {
        self.0
            .borrow()
            .heads
            .iter()
            .map(|h| {
                h.get("grpc-previous-rpc-attempts")
                    .map_or("-".to_owned(), |v| v.to_str().unwrap().to_owned())
            })
            .collect()
    }
}

/// A call on `first` that makes more attempts under `policy`, through
/// `opens`, buffering up to `buffer` bytes of request.
fn retrying_call(
    first: &Fake,
    policy: Policy,
    opens: &Reopener,
    buffer: usize,
) -> Rc<ClientStream> {
    let mut options = options();
    options.retry = Some(RetryOptions {
        reopen: Rc::new(opens.clone()),
        uri: Uri::from_static("http://test.example/test.Svc/Call"),
        headers: HeaderMap::new(),
        policy,
        buffer: ReplayBuffer::new(buffer, BufferPool::new(usize::MAX)),
        throttle: Rc::new(Cell::new(None)),
    });
    Rc::new(ClientStream::new(first.stream(), options))
}

/// Reads the response headers of `call` on a task of their own.
fn headers_of(call: &Rc<ClientStream>) -> rt::JoinHandle<Result<MetadataMap, Status>> {
    let call = call.clone();
    rt::spawn(async move { call.headers().await })
}

/// Waits until `done`, for at most 10 s.
async fn wait_until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        rt::sleep(Duration::from_millis(1)).await;
    }
    panic!("timed out waiting until {what}");
}

fn bytes(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

/// A hedged attempt that opens mid-request gets the messages after it
/// and the end straight away, and is reset when the first attempt wins.
#[test]
fn an_open_hedge_takes_the_rest_of_the_request_then_loses() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        let opens = Reopener::default();
        opens.then(Ok(b.stream()));
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.send_message(bytes("one")).await.unwrap();
        let headers = headers_of(&call);
        wait_until("the hedge has the request so far", || {
            b.messages() == [bytes("one")]
        })
        .await;
        call.send_message(bytes("two")).await.unwrap();
        call.close_send();
        for attempt in [&a, &b] {
            assert_eq!(attempt.messages(), [bytes("one"), bytes("two")]);
            assert!(attempt.ended());
        }
        a.answer();
        headers.await.unwrap().unwrap();
        assert_eq!(b.resets(), [Reset::Cancel]);
        assert!(a.resets().is_empty());
        assert_eq!(opens.previous(), ["1"]);
        assert!(seen.has("attempt Cancelled transparent false"));
    });
}

/// A call that ends while a hedged attempt is open resets that attempt.
#[test]
fn a_call_ended_with_a_hedge_open_resets_it() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        let opens = Reopener::default();
        opens.then(Ok(b.stream()));
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        call.close_send();
        let headers = headers_of(&call);
        wait_until("the hedge is open", || b.head_polls() > 0).await;
        drop(headers);
        call.abort(Status::cancelled("the caller gave up"));
        assert_eq!(a.resets(), [Reset::Cancel]);
        assert_eq!(b.resets(), [Reset::Cancel]);
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.code(), Code::Cancelled);
    });
}

/// A hedged attempt opened after the request ended is sent all of it, end
/// included; one that can't take it still answers, and can win.
#[test]
fn a_hedge_opened_after_the_request_gets_it_whole() {
    rt::test(|| async {
        for send_fails in [false, true] {
            let (a, b) = (Fake::default(), Fake::default());
            b.set(|w| w.send_fails = send_fails);
            let opens = Reopener::default();
            opens.then(Ok(b.stream()));
            let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
            call.send_message(bytes("one")).await.unwrap();
            call.close_send();
            let headers = headers_of(&call);
            wait_until("the hedge is open", || b.head_polls() > 0).await;
            if send_fails {
                assert!(b.messages().is_empty());
                assert!(!b.ended());
            } else {
                assert_eq!(b.messages(), [bytes("one")]);
                assert!(b.ended());
            }
            b.answer();
            headers.await.unwrap().unwrap();
            let resets = a.resets();
            assert!(
                !resets.is_empty() && resets.iter().all(|r| *r == Reset::Cancel),
                "the first attempt lost: {resets:?}"
            );
        }
    });
}

/// A hedged attempt still opening doesn't hold up the others: the first
/// attempt can win meanwhile.
#[test]
fn a_hedge_still_opening_does_not_hold_up_the_first() {
    rt::test(|| async {
        let a = Fake::default();
        let opens = Reopener::default();
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        call.close_send();
        let headers = headers_of(&call);
        wait_until("the hedge is opening", || opens.opened() == 1).await;
        let polls = a.head_polls();
        a.set(|_| {});
        wait_until("the first attempt is polled again", || {
            a.head_polls() > polls
        })
        .await;
        a.answer();
        headers.await.unwrap().unwrap();
        assert!(a.resets().is_empty());
    });
}

/// A call that ends while a hedged attempt is still opening drops the
/// opening: there is no stream to reset yet.
#[test]
fn a_call_ended_with_a_hedge_opening_drops_it() {
    rt::test(|| async {
        let a = Fake::default();
        let opens = Reopener::default();
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        call.close_send();
        let headers = headers_of(&call);
        wait_until("the hedge is opening", || opens.opened() == 1).await;
        drop(headers);
        call.abort(Status::cancelled("the caller gave up"));
        assert_eq!(a.resets(), [Reset::Cancel]);
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.code(), Code::Cancelled);
    });
}

/// An attempt that fails to open counts as a failed attempt: the last one
/// fails the call with its status.
#[test]
fn an_attempt_that_fails_to_open_fails_the_call() {
    rt::test(|| async {
        let a = Fake::default();
        let opens = Reopener::default();
        opens.then(Err(Status::unavailable("no connection")));
        let call = retrying_call(&a, retry(2), &opens, 1 << 16);
        call.close_send();
        a.fail(Status::unavailable("reset"));
        let err = call.headers().await.unwrap_err();
        assert_eq!(
            (err.code(), err.message()),
            (Code::Unavailable, "no connection")
        );
        assert_eq!(opens.previous(), ["1"]);
    });
}

/// A retry on a stream whose pick named labels tells them, and replays
/// a request still open, which then ends on it.
#[test]
fn a_retry_tells_its_labels_and_replays_the_open_request() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        let opens = Reopener::default();
        opens.then(Ok(Labeled::wrap(b.stream(), locality("zone-b"), None)));
        let call = retrying_call(&a, retry(2), &opens, 1 << 16);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.send_message(bytes("one")).await.unwrap();
        let headers = headers_of(&call);
        a.fail(Status::unavailable("reset"));
        wait_until("the retry has the request", || {
            b.messages() == [bytes("one")]
        })
        .await;
        assert!(!b.ended());
        call.close_send();
        assert!(b.ended());
        b.answer();
        headers.await.unwrap().unwrap();
        assert!(seen.has("label grpc.lb.locality zone-b"));
        assert!(seen.has("attempt Unavailable transparent false"));
    });
}

/// A hedged attempt the server refused unprocessed is retried
/// transparently, and its retry can win.
#[test]
fn a_refused_hedge_is_retried_transparently() {
    rt::test(|| async {
        let (a, b, c) = (Fake::default(), Fake::default(), Fake::default());
        b.set(|w| w.refused = true);
        let opens = Reopener::default();
        opens.then(Ok(b.stream()));
        opens.then(Ok(c.stream()));
        let call = retrying_call(&a, hedging(2), &opens, 1 << 16);
        let seen = Seen::default();
        call.add_tap(Box::new(Recorder(seen.clone())));
        call.close_send();
        let headers = headers_of(&call);
        wait_until("the hedge is open", || b.head_polls() > 0).await;
        b.fail(Status::unavailable("refused"));
        wait_until("its transparent retry is open", || c.head_polls() > 0).await;
        c.answer();
        headers.await.unwrap().unwrap();
        let resets = a.resets();
        assert!(
            !resets.is_empty() && resets.iter().all(|r| *r == Reset::Cancel),
            "{resets:?}"
        );
        assert_eq!(opens.previous(), ["1", "1"]);
        assert!(seen.has("attempt Unavailable transparent true"));
    });
}

/// While a retry opens, what was queued for the failed attempt is dropped
/// (the replay buffer has it), new messages are only buffered, and one that
/// outgrows the buffer fails the call: the attempt it would commit to
/// isn't open to take the request.
#[test]
fn the_request_outgrows_the_buffer_while_the_retry_opens() {
    rt::test(|| async {
        let a = Fake::default();
        let opens = Reopener::default();
        let call = retrying_call(&a, retry(2), &opens, 64);
        call.queue_message(ToSend::Plain(bytes("queued")))
            .await
            .unwrap();
        let headers = headers_of(&call);
        a.fail(Status::unavailable("reset"));
        wait_until("the retry is opening", || opens.opened() == 1).await;
        call.flush().await.unwrap();
        call.send_message(bytes("buffered")).await.unwrap();
        assert!(a.chunks().is_empty(), "nothing went to the failed attempt");
        let err = call
            .send_message(Bytes::from(vec![0u8; 100]))
            .await
            .unwrap_err();
        let outgrew = "the request outgrew the retry buffer before an attempt could take it";
        assert_eq!((err.code(), err.message()), (Code::Unavailable, outgrew));
        drop(headers);
        let err = call.headers().await.unwrap_err();
        assert_eq!(err.message(), outgrew);
    });
}

/// A request that ends while no attempt is in flight ends on the retry,
/// replayed whole.
#[test]
fn a_request_ended_between_attempts_ends_on_the_retry() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        let opens = Reopener::default();
        let call = retrying_call(&a, retry(2), &opens, 1 << 16);
        call.send_message(bytes("one")).await.unwrap();
        let headers = headers_of(&call);
        a.fail(Status::unavailable("reset"));
        wait_until("the retry is opening", || opens.opened() == 1).await;
        call.close_send();
        assert!(!a.ended(), "the failed attempt is not ended");
        opens.open_waiting(Ok(b.stream()));
        wait_until("the retry has the request", || b.ended()).await;
        assert_eq!(b.messages(), [bytes("one")]);
        b.answer();
        headers.await.unwrap().unwrap();
    });
}

/// A message the first attempt can't take is left to the retry, which
/// replays it.
#[test]
fn a_send_the_first_attempt_refuses_is_left_to_the_retry() {
    rt::test(|| async {
        let (a, b) = (Fake::default(), Fake::default());
        a.set(|w| w.capacity = Capacity::Closed);
        let opens = Reopener::default();
        opens.then(Ok(b.stream()));
        let call = retrying_call(&a, retry(2), &opens, 1 << 16);
        call.send_message(bytes("one")).await.unwrap();
        assert!(a.chunks().is_empty());
        call.close_send();
        a.fail(Status::unavailable("reset"));
        let headers = headers_of(&call);
        wait_until("the retry has the request", || b.ended()).await;
        assert_eq!(b.messages(), [bytes("one")]);
        b.answer();
        headers.await.unwrap().unwrap();
    });
}
