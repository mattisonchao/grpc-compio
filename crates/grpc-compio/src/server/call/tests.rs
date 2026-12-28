use std::cell::RefCell;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Response};

use super::{CallState, Outcome};
use crate::codec::{Chunk, ToSend};
use crate::server::stream::{ServerStream, StreamGone};
use crate::service::CallHook;
use crate::{Code, Status};

/// A stream in memory whose sends can fail, as when the client is gone
/// before the transport reports the reset.
#[derive(Clone, Default)]
struct Fake(Rc<RefCell<FakeState>>);

#[derive(Default)]
struct FakeState {
    /// Sends fail.
    gone: bool,
    /// The client's `SETTINGS_MAX_HEADER_LIST_SIZE`.
    limit: Option<u32>,
    /// The `grpc-status` that went out, in trailers or Trailers-Only.
    sent: Option<String>,
    headers: usize,
    /// The request pieces still to read; `Err` fails the read.
    request: std::collections::VecDeque<Result<Bytes, StreamGone>>,
    /// The request ended once its pieces are read.
    request_ended: bool,
    /// Waiting for send window fails: the client is gone.
    no_capacity: bool,
    /// Message sends fail, though headers still go.
    data_fails: bool,
    /// The messages sent.
    data: usize,
}

impl Fake {
    fn record(&self, headers: &HeaderMap) {
        if let Some(code) = headers.get("grpc-status") {
            self.0.borrow_mut().sent = Some(code.to_str().unwrap().to_owned());
        }
    }
}

impl ServerStream for Fake {
    fn poll_data(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        let mut s = self.0.borrow_mut();
        match s.request.pop_front() {
            Some(piece) => Poll::Ready(Some(piece)),
            None if s.request_ended => Poll::Ready(None),
            None => Poll::Pending,
        }
    }

    fn release_capacity(&mut self, _n: usize) {}

    fn poll_reset(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Pending
    }

    fn send_headers(&mut self, head: Response<()>, _end: bool) -> Result<(), StreamGone> {
        if self.0.borrow().gone {
            return Err(StreamGone);
        }
        self.0.borrow_mut().headers += 1;
        self.record(head.headers());
        Ok(())
    }

    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamGone>> {
        if self.0.borrow().no_capacity {
            return Poll::Ready(Err(StreamGone));
        }
        Poll::Ready(Ok(()))
    }

    fn send_data(&mut self, _chunk: Chunk) -> Result<(), StreamGone> {
        let mut s = self.0.borrow_mut();
        if s.gone || s.data_fails {
            return Err(StreamGone);
        }
        s.data += 1;
        Ok(())
    }

    fn send_trailers(&mut self, trailers: HeaderMap) -> Result<(), StreamGone> {
        if self.0.borrow().gone {
            return Err(StreamGone);
        }
        self.record(&trailers);
        Ok(())
    }

    fn peer_header_limit(&self) -> Option<u32> {
        self.0.borrow().limit
    }

    fn reset(&mut self, _code: u32) {
        self.0.borrow_mut().gone = true;
    }
}

/// A hook that keeps the statuses its `on_end` saw.
#[derive(Clone, Default)]
struct Ends(Rc<RefCell<Vec<Status>>>);

impl CallHook for Ends {
    fn on_end(&self, status: &mut Status) {
        self.0.borrow_mut().push(status.clone());
    }
}

impl Ends {
    fn codes(&self) -> Vec<Code> {
        self.0.borrow().iter().map(Status::code).collect()
    }
}

fn call(fake: &Fake) -> CallState<Fake> {
    let content_type = HeaderValue::from_static("application/grpc");
    CallState::new(fake.clone(), content_type, 1024)
}

/// Bug 12: the headers can't go out because the client is gone, before the
/// transport reported a reset. The hooks end CANCELLED, as the observer
/// does, not with the handler's status.
#[test]
fn a_client_gone_while_the_status_goes_out_ends_the_hooks_cancelled() {
    let fake = Fake::default();
    let ends = Ends::default();
    let mut state = call(&fake);
    state.add_hook(Box::new(ends.clone()));
    state.request_headers();
    fake.0.borrow_mut().gone = true;
    state.finish(Outcome::Done(Status::ok("")));
    assert_eq!(ends.codes(), [Code::Cancelled]);
    assert_eq!(fake.0.borrow().headers, 0);
}

/// Bug 13: the handler's status doesn't fit the client's header limit, so
/// another goes out. The hooks see the status that goes out.
#[test]
fn hooks_see_the_status_that_replaces_one_too_big_for_the_client() {
    let fake = Fake::default();
    fake.0.borrow_mut().limit = Some(200);
    let ends = Ends::default();
    let mut state = call(&fake);
    state.add_hook(Box::new(ends.clone()));
    state.request_headers();
    let big = Status::new(Code::NotFound, "x".repeat(1000));
    state.finish(Outcome::Done(big));
    assert_eq!(fake.0.borrow().headers, 1, "the response headers went out");
    let sent = fake.0.borrow().sent.clone();
    assert_eq!(sent.as_deref(), Some("8"), "RESOURCE_EXHAUSTED went out");
    assert_eq!(ends.codes(), [Code::ResourceExhausted]);
}

/// Bug 13, Trailers-Only: the same when the status is the whole response.
#[test]
fn hooks_see_the_status_that_replaces_a_trailers_only_one_too_big() {
    let fake = Fake::default();
    fake.0.borrow_mut().limit = Some(200);
    let ends = Ends::default();
    let mut state = call(&fake);
    state.add_hook(Box::new(ends.clone()));
    let big = Status::new(Code::NotFound, "x".repeat(1000));
    state.finish(Outcome::Done(big));
    let sent = fake.0.borrow().sent.clone();
    assert_eq!(sent.as_deref(), Some("8"), "RESOURCE_EXHAUSTED went out");
    assert_eq!(ends.codes(), [Code::ResourceExhausted]);
}

/// Bug 14: a hook attached once the call has ended still gets `on_end`,
/// at once, with the call's status.
#[test]
fn a_hook_attached_after_the_end_gets_on_end_at_once() {
    let fake = Fake::default();
    let mut state = call(&fake);
    state.finish(Outcome::Done(Status::not_found("nope")));
    let late = Ends::default();
    state.add_hook(Box::new(late.clone()));
    assert_eq!(late.codes(), [Code::NotFound]);
    drop(state);
    assert_eq!(late.codes(), [Code::NotFound], "only once");

    // And after a reset, CANCELLED.
    let mut state = call(&fake);
    state.finish(Outcome::Gone);
    let late = Ends::default();
    state.add_hook(Box::new(late.clone()));
    assert_eq!(late.codes(), [Code::Cancelled]);
}

/// A request piece: `len` bytes of message after its prefix, of which only
/// the first `have` are here.
fn prefix_and(len: usize, have: usize) -> Bytes {
    let mut piece = vec![0];
    piece.extend_from_slice(&u32::try_from(len).unwrap().to_be_bytes());
    piece.resize(5 + have, 7);
    Bytes::from(piece)
}

/// Queues request pieces on the fake stream.
fn arrive(fake: &Fake, pieces: impl IntoIterator<Item = Bytes>, ended: bool) {
    let mut s = fake.0.borrow_mut();
    s.request.extend(pieces.into_iter().map(Ok));
    s.request_ended = ended;
}

fn noop() -> Context<'static> {
    Context::from_waker(std::task::Waker::noop())
}

/// A call counting against a budget of `max` bytes on a slot of its own.
fn budgeted(fake: &Fake, max: usize) -> (CallState<Fake>, Rc<crate::server::load::SlotLoad>) {
    use crate::server::LoadShed;
    use crate::server::load::SlotLoad;
    let load = Rc::new(SlotLoad::new(LoadShed::new().max_buffered_bytes(max)));
    let mut state = call(fake);
    let held = load.buffer().unwrap().expect("a budget");
    let observer = crate::service::Observer::default();
    let peer = Some("127.0.0.1:9".parse().unwrap());
    state.count_against(super::Budget::new(held, observer, peer));
    (state, load)
}

/// A hook whose response-header hook panics.
struct PanicsOnHeaders;

impl CallHook for PanicsOnHeaders {
    fn on_response_headers(&self, _metadata: &mut crate::metadata::MetadataMap) {
        panic!("response headers hook");
    }
}

/// A hook that ends every call with a status too big for any client.
struct Bloats;

impl CallHook for Bloats {
    fn on_end(&self, status: &mut Status) {
        *status = Status::new(Code::NotFound, "x".repeat(1000));
    }
}

/// Bytes that are not yet a whole prefix are counted, and the message is
/// checked against the budget once its prefix is here.
#[test]
fn a_budget_waits_for_the_whole_prefix() {
    let fake = Fake::default();
    let (mut state, _load) = budgeted(&fake, 1000);
    arrive(&fake, [Bytes::from_static(&[0, 0, 0])], false);
    assert!(state.poll_inbound(&mut noop()).is_pending());
    assert_eq!(state.buffered(), 3);
    assert!(state.inbound.over_budget.is_none());
    arrive(&fake, [Bytes::from_static(&[0, 2, 1, 2])], true);
    assert!(state.poll_inbound(&mut noop()).is_pending());
    let message = state.poll_next(&mut noop());
    assert!(matches!(message, Poll::Ready(Ok(Some(m))) if m[..] == [1, 2]));
}

/// A message over the length limit is left to the deframer, which refuses
/// it, instead of failing the budget.
#[test]
fn a_message_past_the_length_limit_is_refused_by_the_deframer() {
    let fake = Fake::default();
    let (mut state, _load) = budgeted(&fake, 100);
    arrive(&fake, [prefix_and(5000, 10)], false);
    assert!(state.poll_inbound(&mut noop()).is_pending());
    assert!(state.inbound.over_budget.is_none(), "not the budget's call");
    let Poll::Ready(Err(status)) = state.poll_next(&mut noop()) else {
        panic!("the message is too long");
    };
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert!(
        status.message().contains("over the 1024 byte limit"),
        "{status:?}"
    );
}

/// A message that doesn't fit the budget fails the call, and says so in a
/// debug event naming the peer.
#[test]
fn a_call_past_its_budget_fails_with_a_debug_event() {
    let events = Capture::default();
    crate::test_support::keep_a_second_dispatcher();
    tracing::subscriber::with_default(events.clone(), || {
        let fake = Fake::default();
        let (mut state, _load) = budgeted(&fake, 100);
        arrive(&fake, [prefix_and(500, 10)], false);
        assert!(state.poll_inbound(&mut noop()).is_pending());
        let Poll::Ready(Err(status)) = state.poll_next(&mut noop()) else {
            panic!("the call failed");
        };
        assert_eq!(status.code(), Code::ResourceExhausted);
    });
    let logged = events.0.lock().unwrap().join("\n");
    assert!(
        logged.contains("call failed past the memory budget") && logged.contains("127.0.0.1:9"),
        "{logged}"
    );
}

/// A read after the call ended fails CANCELLED; a send then is dropped.
#[test]
fn reads_fail_and_sends_are_dropped_once_the_call_ended() {
    let fake = Fake::default();
    let mut state = call(&fake);
    state.finish(Outcome::Done(Status::ok("")));
    let Poll::Ready(Err(status)) = state.poll_next(&mut noop()) else {
        panic!("a read fails");
    };
    assert_eq!(status.code(), Code::Cancelled);
    assert_eq!(status.message(), "the call has ended");
    let mut message = Some(ToSend::Plain(Bytes::from_static(b"late")));
    assert!(matches!(
        state.poll_send(&mut noop(), &mut message),
        Poll::Ready(Ok(()))
    ));
    assert!(message.is_none(), "dropped");
    assert!(state.outbound.outbox.is_empty());
}

/// Sending nothing is done at once.
#[test]
fn sending_no_message_is_done_at_once() {
    let fake = Fake::default();
    let mut state = call(&fake);
    assert!(matches!(
        state.poll_send(&mut noop(), &mut None),
        Poll::Ready(Ok(()))
    ));
    assert!(state.outbound.outbox.is_empty());
}

/// A message compressed by the caller goes past the hooks as it is.
#[test]
fn a_precompressed_message_skips_the_response_hooks() {
    let fake = Fake::default();
    let mut state = call(&fake);
    state.add_hook(Box::new(Ends::default()));
    let mut message = Some(ToSend::Compressed(Bytes::from_static(b"zz")));
    assert!(matches!(
        state.poll_send(&mut noop(), &mut message),
        Poll::Ready(Ok(()))
    ));
    // Its prefix, flagged compressed, then the two bytes.
    assert_eq!(state.outbound.outbox.next_len(), Some(7));
}

/// Asking for the headers twice asks once; they go out once.
#[test]
fn headers_asked_for_twice_go_out_once() {
    let fake = Fake::default();
    let mut state = call(&fake);
    state.request_headers();
    state.request_headers();
    assert_eq!(state.outbound.head, super::Head::Wanted);
    state.finish(Outcome::Done(Status::ok("")));
    assert_eq!(fake.0.borrow().headers, 1);
}

/// The request is at its end once it ended and every message was taken.
#[test]
fn the_request_ends_when_ended_and_taken() {
    use crate::server::CallHandle;
    let fake = Fake::default();
    let cell = RefCell::new(call(&fake));
    arrive(&fake, [prefix_and(1, 1)], true);
    assert!(cell.borrow_mut().poll_inbound(&mut noop()).is_pending());
    assert!(!cell.is_end_stream(), "a message is left");
    assert!(matches!(
        cell.poll_next(&mut noop()),
        Poll::Ready(Ok(Some(_)))
    ));
    assert!(cell.is_end_stream());
}

/// The headers can't go out to a client that is gone: the outbound side is
/// done at once, and the call fails CANCELLED.
#[test]
fn queued_messages_to_a_gone_client_fail_the_call() {
    let fake = Fake::default();
    let mut state = call(&fake);
    let mut message = Some(ToSend::Plain(Bytes::from_static(b"m")));
    assert!(state.poll_send(&mut noop(), &mut message).is_ready());
    fake.0.borrow_mut().gone = true;
    assert!(state.poll_outbound(&mut noop()).is_ready());
    assert_eq!(
        state.failed.as_ref().map(Status::code),
        Some(Code::Cancelled)
    );
}

/// The client gone while a message waits for window, or as it is sent,
/// fails the call CANCELLED and drops what is queued.
#[test]
fn a_client_gone_mid_send_fails_the_call_cancelled() {
    for no_capacity in [true, false] {
        let fake = Fake::default();
        let mut state = call(&fake);
        let mut message = Some(ToSend::Plain(Bytes::from_static(b"m")));
        assert!(state.poll_send(&mut noop(), &mut message).is_ready());
        {
            let mut s = fake.0.borrow_mut();
            s.no_capacity = no_capacity;
            s.data_fails = !no_capacity;
        }
        assert!(state.poll_outbound(&mut noop()).is_ready());
        let failed = state.failed.clone().expect("the call failed");
        assert_eq!(failed.code(), Code::Cancelled);
        assert_eq!(failed.message(), "the client is gone");
        assert!(state.outbound.outbox.is_empty(), "nothing left to send");
        assert_eq!(fake.0.borrow().headers, 1, "the headers went first");
    }
}

/// A response-header hook that panics fails the call UNKNOWN; the headers
/// still go out.
#[test]
fn a_panicking_header_hook_fails_the_call_unknown() {
    let fake = Fake::default();
    let mut state = call(&fake);
    state.add_hook(Box::new(PanicsOnHeaders));
    state.request_headers();
    assert!(state.poll_outbound(&mut noop()).is_pending());
    assert_eq!(fake.0.borrow().headers, 1);
    assert_eq!(state.failed.as_ref().map(Status::code), Some(Code::Unknown));
    assert!(state.take_hook_panic().is_some());
}

/// At the end, a response-header hook that panics makes the status UNKNOWN.
#[test]
fn a_header_hook_panicking_at_the_end_ends_the_call_unknown() {
    let fake = Fake::default();
    let mut state = call(&fake);
    state.add_hook(Box::new(PanicsOnHeaders));
    state.request_headers();
    state.finish(Outcome::Done(Status::ok("")));
    assert_eq!(fake.0.borrow().sent.as_deref(), Some("2"));
}

/// Only the first end counts.
#[test]
fn a_call_ends_once() {
    let fake = Fake::default();
    let ends = Ends::default();
    let mut state = call(&fake);
    state.add_hook(Box::new(ends.clone()));
    state.finish(Outcome::Done(Status::not_found("first")));
    state.finish(Outcome::Done(Status::ok("second")));
    assert_eq!(ends.codes(), [Code::NotFound]);
    assert_eq!(fake.0.borrow().sent.as_deref(), Some("5"));
}

/// A message that can't go out at the end means the client is gone: the
/// hooks end CANCELLED and no status goes out.
#[test]
fn a_message_failing_at_the_end_ends_the_call_cancelled() {
    let fake = Fake::default();
    let ends = Ends::default();
    let mut state = call(&fake);
    state.add_hook(Box::new(ends.clone()));
    let mut message = Some(ToSend::Plain(Bytes::from_static(b"m")));
    assert!(state.poll_send(&mut noop(), &mut message).is_ready());
    fake.0.borrow_mut().data_fails = true;
    state.finish(Outcome::Done(Status::ok("")));
    assert_eq!(ends.codes(), [Code::Cancelled]);
    assert_eq!(fake.0.borrow().sent, None);
}

/// Trailers a hook made too big for the client are replaced by
/// RESOURCE_EXHAUSTED.
#[test]
fn trailers_a_hook_made_too_big_are_replaced() {
    let fake = Fake::default();
    fake.0.borrow_mut().limit = Some(200);
    let mut state = call(&fake);
    state.add_hook(Box::new(Bloats));
    let mut message = Some(ToSend::Plain(Bytes::from_static(b"m")));
    assert!(state.poll_send(&mut noop(), &mut message).is_ready());
    assert!(state.poll_outbound(&mut noop()).is_pending());
    assert_eq!(fake.0.borrow().data, 1, "the message went out");
    state.finish(Outcome::Done(Status::ok("")));
    assert_eq!(fake.0.borrow().sent.as_deref(), Some("8"));
}

/// News from the request wakes a handler waiting for it on another task.
#[test]
fn request_data_wakes_the_waiting_reader() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Count(AtomicUsize);
    impl std::task::Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let fake = Fake::default();
    let mut state = call(&fake);
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let reader = std::task::Waker::from(count.clone());
    assert!(
        state
            .poll_next(&mut Context::from_waker(&reader))
            .is_pending()
    );
    arrive(&fake, [prefix_and(1, 1)], false);
    assert!(state.poll_inbound(&mut noop()).is_pending());
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
}

/// A subscriber that keeps every event, with its fields, as text.
#[derive(Clone, Default)]
struct Capture(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn a_trailers_only_answer_drops_a_content_length() {
    // The transport frames the body: a handler's content-length would
    // contradict it (#200).
    let mut metadata = HeaderMap::new();
    metadata.insert("content-length", HeaderValue::from_static("45"));
    metadata.insert("x-kept", HeaderValue::from_static("1"));
    let answer = super::trailers_only(
        http::StatusCode::OK,
        HeaderValue::from_static("application/grpc"),
        &mut metadata,
        &Status::new(Code::NotFound, "no"),
    );
    assert!(!answer.headers().contains_key("content-length"));
    assert_eq!(answer.headers()["x-kept"], "1");
    assert_eq!(answer.headers()["grpc-status"], "5");
}

mod shield;
