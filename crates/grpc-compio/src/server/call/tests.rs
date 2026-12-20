use std::cell::RefCell;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Response};

use super::{CallState, Outcome};
use crate::codec::Chunk;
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
        Poll::Ready(None)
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
        Poll::Ready(Ok(()))
    }

    fn send_data(&mut self, _chunk: Chunk) -> Result<(), StreamGone> {
        if self.0.borrow().gone {
            return Err(StreamGone);
        }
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
