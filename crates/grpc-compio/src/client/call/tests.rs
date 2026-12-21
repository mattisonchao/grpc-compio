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

mod retrying;
mod stream;

/// Optional labels naming `locality`, as a pick sets them.
fn locality(name: &str) -> OptionalLabels {
    let mut labels = OptionalLabels::default();
    labels.set(LOCALITY_LABEL, Rc::from(name));
    labels
}
