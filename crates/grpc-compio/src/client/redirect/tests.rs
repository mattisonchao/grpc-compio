//! [`Redirecting`] on scripted streams: what it sends again, when it
//! follows a redirect and when it lets one through.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::{Buf, Bytes};
use http::{HeaderMap, HeaderValue, Request, StatusCode};

use super::*;
use crate::client::transport::{CallStream, Head, Reset, StreamClosed};
use crate::codec::Chunk;
use crate::routing::{KeyRange, RouteKey, SlotId};
use crate::{Code, Status};

/// One scripted stream's wire.
#[derive(Default)]
struct Wire {
    head: Option<Result<Head, Status>>,
    body: VecDeque<Bytes>,
    body_ends: bool,
    /// What the body fails with once its messages are read, if it does.
    body_fails: Option<Status>,
    trailers: Option<Option<HeaderMap>>,
    closed_for_sending: bool,
    sent: Vec<Bytes>,
    ended: bool,
    resets: Vec<Reset>,
    released: usize,
    refused: bool,
    waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct Fake(Rc<RefCell<Wire>>);

impl Fake {
    fn stream(&self) -> Box<dyn CallStream> {
        Box::new(FakeStream(self.clone()))
    }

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

    /// Answers Trailers-Only with `headers`.
    fn trailers_only(&self, headers: HeaderMap) {
        self.set(|w| w.head = Some(Ok(head(true, headers))));
    }

    /// Answers with headers, `body` and then `trailers`.
    fn respond(&self, body: &[&'static [u8]], trailers: HeaderMap) {
        self.set(|w| {
            w.head = Some(Ok(head(false, HeaderMap::new())));
            w.body = body.iter().map(|b| Bytes::from_static(b)).collect();
            w.body_ends = true;
            w.trailers = Some(Some(trailers));
        });
    }

    fn sent(&self) -> Vec<Bytes> {
        self.0.borrow().sent.clone()
    }

    fn ended(&self) -> bool {
        self.0.borrow().ended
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
    fn poll_capacity(&mut self, _: &mut Context<'_>, _: usize) -> Poll<Result<(), StreamClosed>> {
        match self.0.0.borrow().closed_for_sending {
            false => Poll::Ready(Ok(())),
            true => Poll::Ready(Err(StreamClosed)),
        }
    }

    fn send_data(&mut self, mut chunk: Chunk) -> Result<(), StreamClosed> {
        let mut wire = self.0.0.borrow_mut();
        if wire.closed_for_sending {
            return Err(StreamClosed);
        }
        wire.sent.push(chunk.copy_to_bytes(chunk.remaining()));
        Ok(())
    }

    fn close_send(&mut self) {
        self.0.0.borrow_mut().ended = true;
    }

    fn reset(&mut self, reset: Reset) {
        self.0.0.borrow_mut().resets.push(reset);
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, _: bool) -> Poll<Result<Head, Status>> {
        let head = self.0.0.borrow_mut().head.take();
        match head {
            Some(head) => Poll::Ready(head),
            None => self.pending(cx),
        }
    }

    fn poll_data(&mut self, cx: &mut Context<'_>, _: bool) -> Poll<Option<Result<Bytes, Status>>> {
        let (data, ends, fails) = {
            let mut wire = self.0.0.borrow_mut();
            let data = wire.body.pop_front();
            let fails = data.is_none().then(|| wire.body_fails.take()).flatten();
            (data, wire.body_ends, fails)
        };
        match (data, fails) {
            (Some(data), _) => Poll::Ready(Some(Ok(data))),
            (None, Some(status)) => Poll::Ready(Some(Err(status))),
            (None, None) if ends => Poll::Ready(None),
            (None, None) => self.pending(cx),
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

fn head(end_stream: bool, headers: HeaderMap) -> Head {
    Head {
        status: StatusCode::OK,
        headers,
        end_stream,
    }
}

fn status(code: Code) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("grpc-status", HeaderValue::from(i32::from(code)));
    headers
}

/// The trailers of a redirect to `addr`.
fn redirect(addr: &'static str) -> HeaderMap {
    let target = RemoteTarget::new(addr.parse().expect("an authority"))
        .with_slot(SlotId::new(2))
        .with_range(KeyRange::new(RouteKey::from(0x10), RouteKey::from(0x20)));
    let status = target.to_status();
    let mut headers = status.metadata().clone().into_headers();
    headers.insert("grpc-status", HeaderValue::from_static("14"));
    headers
}

/// A channel whose redirects and fail-overs open the scripted streams in
/// turn, or fail once there are none. The servers they open on are
/// numbered from 1, in the order they were opened.
struct Channel {
    streams: RefCell<VecDeque<Fake>>,
    followed: RefCell<Vec<RemoteTarget>>,
    /// The lost servers it was asked to fail over from.
    failed_over: RefCell<Vec<ServerRef>>,
    /// The servers it was told it lost.
    lost: RefCell<Vec<ServerRef>>,
    max: u32,
    /// While set, opens wait.
    hold: Rc<std::cell::Cell<bool>>,
}

impl Channel {
    /// Opens the next scripted stream, with `head`.
    fn open(&self, head: &Request<()>) -> FollowFuture {
        assert_eq!(
            head.uri(),
            "http://a:1/s/M",
            "reopened with the attempt's head"
        );
        let opened = self.followed.borrow().len() + self.failed_over.borrow().len();
        let server = u32::try_from(opened).expect("few");
        let next = self.streams.borrow_mut().pop_front();
        let hold = self.hold.clone();
        Box::pin(async move {
            poll_fn(|_| match hold.get() {
                true => Poll::Pending,
                false => Poll::Ready(()),
            })
            .await;
            match next {
                Some(fake) => Ok((fake.stream(), server)),
                None => Err(Status::unavailable("out of reach")),
            }
        })
    }
}

impl Follow for Channel {
    fn follow(&self, to: RemoteTarget, _: &Rc<RedirectedCall>, head: Request<()>) -> FollowFuture {
        self.followed.borrow_mut().push(to);
        self.open(&head)
    }

    fn fail_over(
        &self,
        _: &Rc<RedirectedCall>,
        lost: ServerRef,
        head: Request<()>,
    ) -> FollowFuture {
        self.failed_over.borrow_mut().push(lost);
        self.open(&head)
    }

    fn max_redirects(&self) -> u32 {
        self.max
    }

    fn lost(&self, server: ServerRef) {
        self.lost.borrow_mut().push(server);
    }
}

struct Setup {
    channel: Rc<Channel>,
    stream: Box<dyn CallStream>,
}

fn setup(first: &Fake, next: &[&Fake], limit: usize) -> Setup {
    setup_call(first, next, limit, http::Extensions::new())
}

/// [`setup`], for a call with `extensions`.
fn setup_call(first: &Fake, next: &[&Fake], limit: usize, extensions: http::Extensions) -> Setup {
    let channel = Rc::new(Channel {
        streams: RefCell::new(next.iter().map(|f| (*f).clone()).collect()),
        followed: RefCell::default(),
        failed_over: RefCell::default(),
        lost: RefCell::default(),
        max: 3,
        hold: Rc::default(),
    });
    let follow: Rc<dyn Follow> = channel.clone();
    let call = Rc::new(RedirectedCall {
        path: "/s/M".into(),
        extensions: Rc::new(extensions),
        deadline: None,
        follow: Rc::downgrade(&follow),
        buffer_limit: limit,
        server: 0,
        lost: std::cell::Cell::default(),
    });
    let head = AttemptHead {
        uri: "http://a:1/s/M".parse().expect("a uri"),
        headers: HeaderMap::new(),
    };
    Setup {
        stream: Redirecting::wrap(first.stream(), call, head),
        channel,
    }
}

fn chunk(bytes: &'static [u8]) -> Chunk {
    Chunk::raw(Bytes::from_static(bytes))
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    let mut f = std::pin::pin!(f);
    let mut cx = Context::from_waker(Waker::noop());
    match f.as_mut().poll(&mut cx) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the scripted streams answered everything"),
    }
}

fn head_of(stream: &mut Box<dyn CallStream>) -> Result<Head, Status> {
    block_on(poll_fn(|cx| stream.poll_head(cx, false)))
}

fn data_of(stream: &mut Box<dyn CallStream>) -> Option<Result<Bytes, Status>> {
    block_on(poll_fn(|cx| stream.poll_data(cx, false)))
}

fn trailers_of(stream: &mut Box<dyn CallStream>) -> Option<HeaderMap> {
    block_on(poll_fn(|cx| stream.poll_trailers(cx)))
}

#[test]
fn a_trailers_only_redirect_sends_the_request_again_at_the_target() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[&b], 1024);
    stream.send_data(chunk(b"one")).expect("sent");
    stream.send_last_data(chunk(b"two")).expect("sent");
    a.trailers_only(redirect("b:2"));
    b.respond(&[b"answer"], status(Code::Ok));

    let head = head_of(&mut stream).expect("the target's head");
    assert!(!head.end_stream);
    assert_eq!(data_of(&mut stream).expect("data").expect("ok"), "answer");
    assert!(data_of(&mut stream).is_none());
    assert_eq!(trailers_of(&mut stream), Some(status(Code::Ok)));

    assert_eq!(a.sent(), [&b"one"[..], b"two"]);
    assert_eq!(b.sent(), [&b"one"[..], b"two"], "sent again");
    assert!(b.ended(), "ended again");
    assert_eq!(
        a.0.borrow().resets,
        [Reset::NoError],
        "the old stream is let go"
    );
    let followed = channel.followed.borrow();
    assert_eq!(followed.len(), 1);
    assert_eq!(followed[0].addr(), "b:2");
    assert_eq!(followed[0].slot(), Some(SlotId::new(2)));
}

#[test]
fn what_is_sent_while_the_target_opens_goes_there() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel: _channel,
        mut stream,
    } = setup(&a, &[&b], 1024);
    stream.send_data(chunk(b"one")).expect("sent");
    // The server answered: the stream takes no more, but the call may be
    // redirected, so what it sends is kept.
    a.set(|w| w.closed_for_sending = true);
    a.trailers_only(redirect("b:2"));
    let capacity = block_on(poll_fn(|cx| stream.poll_capacity(cx, 3)));
    assert!(capacity.is_ok());
    stream.send_data(chunk(b"two")).expect("kept");
    stream.close_send();
    b.respond(&[b"answer"], status(Code::Ok));
    head_of(&mut stream).expect("the target's head");
    assert_eq!(b.sent(), [&b"one"[..], b"two"]);
    assert!(b.ended());
}

#[test]
fn a_redirect_after_headers_and_before_a_message_continues_at_the_target() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel: _channel,
        mut stream,
    } = setup(&a, &[&b], 1024);
    stream.send_last_data(chunk(b"req")).expect("sent");
    a.respond(&[], redirect("b:2"));
    head_of(&mut stream).expect("a's headers go up");
    b.respond(&[b"m1", b"m2"], status(Code::Ok));
    assert_eq!(data_of(&mut stream).expect("data").expect("ok"), "m1");
    assert_eq!(data_of(&mut stream).expect("data").expect("ok"), "m2");
    assert!(data_of(&mut stream).is_none());
    assert_eq!(trailers_of(&mut stream), Some(status(Code::Ok)));
    assert_eq!(b.sent(), [&b"req"[..]]);
}

#[test]
fn a_target_that_answers_trailers_only_after_headers_ends_the_response() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel: _channel,
        mut stream,
    } = setup(&a, &[&b], 1024);
    stream.close_send();
    a.respond(&[], redirect("b:2"));
    head_of(&mut stream).expect("a's headers");
    b.trailers_only(status(Code::NotFound));
    assert!(data_of(&mut stream).is_none());
    assert!(data_of(&mut stream).is_none(), "and stays ended");
    assert_eq!(trailers_of(&mut stream), Some(status(Code::NotFound)));
}

#[test]
fn a_redirect_after_a_message_goes_up() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[], 1024);
    a.respond(&[b"m1"], redirect("b:2"));
    head_of(&mut stream).expect("headers");
    assert_eq!(data_of(&mut stream).expect("data").expect("ok"), "m1");
    assert!(data_of(&mut stream).is_none());
    assert_eq!(trailers_of(&mut stream), Some(redirect("b:2")));
    assert!(channel.followed.borrow().is_empty());
}

#[test]
fn redirects_past_the_limit_go_up() {
    let fakes: Vec<Fake> = (0..4).map(|_| Fake::default()).collect();
    for fake in &fakes {
        fake.trailers_only(redirect("b:2"));
    }
    let next: Vec<&Fake> = fakes[1..].iter().collect();
    let Setup {
        channel,
        mut stream,
    } = setup(&fakes[0], &next, 1024);
    stream.close_send();
    let head = head_of(&mut stream).expect("a head");
    assert!(head.end_stream);
    assert_eq!(head.headers, redirect("b:2"), "the fourth redirect goes up");
    assert_eq!(channel.followed.borrow().len(), 3);
}

#[test]
fn a_request_over_the_buffer_is_not_redirected() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[], 4);
    stream.send_data(chunk(b"12345")).expect("sent");
    a.trailers_only(redirect("b:2"));
    let head = head_of(&mut stream).expect("a head");
    assert_eq!(head.headers, redirect("b:2"));
    assert!(channel.followed.borrow().is_empty());
    // And a closed stream says so now.
    a.set(|w| w.closed_for_sending = true);
    let capacity = block_on(poll_fn(|cx| stream.poll_capacity(cx, 1)));
    assert!(capacity.is_err());
    assert!(stream.send_data(chunk(b"x")).is_err());
}

#[test]
fn a_target_out_of_reach_fails_the_call() {
    let a = Fake::default();
    let Setup {
        channel: _channel,
        mut stream,
    } = setup(&a, &[], 1024);
    a.trailers_only(redirect("b:2"));
    let Err(failed) = head_of(&mut stream) else {
        panic!("no target");
    };
    assert_eq!(failed.code(), Code::Unavailable);
    assert_eq!(data_of(&mut stream).map(|d| d.is_err()), Some(true));
    assert_eq!(trailers_of(&mut stream), None);
    assert!(!stream.refused());
    assert!(stream.closed().is_none());
    assert!(stream.peer().addr.is_none());
    assert!(stream.target().is_none());
    assert!(stream.labels().is_none());
    assert!(stream.send_data(chunk(b"x")).is_err());
    let capacity = block_on(poll_fn(|cx| stream.poll_capacity(cx, 1)));
    assert!(capacity.is_err());
    // Nothing to end.
    stream.close_send();
}

#[test]
fn other_answers_go_through() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[], 1024);
    a.trailers_only(status(Code::Unavailable));
    let head = head_of(&mut stream).expect("a head");
    assert_eq!(head.headers, status(Code::Unavailable));
    assert!(channel.followed.borrow().is_empty());
    // Committed: sends go straight through.
    stream.send_data(chunk(b"x")).expect("sent");
    stream.send_last_data(chunk(b"y")).expect("sent");
    stream.close_send();
    stream.release_capacity(3);
    assert_eq!(a.0.borrow().released, 3);
    stream.reset(Reset::Cancel);
    assert_eq!(a.0.borrow().resets, [Reset::Cancel]);
}

#[test]
fn a_redirect_without_a_channel_goes_up() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[], 1024);
    drop(channel);
    a.trailers_only(redirect("b:2"));
    let head = head_of(&mut stream).expect("a head");
    assert_eq!(head.headers, redirect("b:2"));
}

#[test]
fn a_reset_while_reopening_cancels_the_open() {
    let a = Fake::default();
    let b = Fake::default();
    let Setup {
        channel: _channel,
        mut stream,
    } = setup(&a, &[&b], 1024);
    a.respond(&[], redirect("b:2"));
    head_of(&mut stream).expect("headers");
    // b hasn't answered: the reopened call waits.
    let mut cx = Context::from_waker(Waker::noop());
    assert!(stream.poll_data(&mut cx, false).is_pending());
    stream.reset(Reset::Cancel);
    assert_eq!(b.0.borrow().resets, [Reset::Cancel]);
}

#[test]
fn redirect_of_reads_only_unavailable_with_a_target() {
    assert!(redirect_of(&redirect("b:2")).is_some());
    assert!(redirect_of(&status(Code::Unavailable)).is_none());
    let mut not_unavailable = redirect("b:2");
    not_unavailable.insert("grpc-status", HeaderValue::from_static("5"));
    assert!(redirect_of(&not_unavailable).is_none());
    let mut malformed = redirect("b:2");
    malformed.insert(TO, HeaderValue::from_static("no-port"));
    assert!(redirect_of(&malformed).is_none());
    assert!(redirect_of(&HeaderMap::new()).is_none());
}

#[test]
fn a_stream_that_fails_unanswered_tells_the_channel_its_server() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[&b], 1024);
    a.trailers_only(redirect("b:2"));
    b.set(|w| w.head = Some(Err(Status::unavailable("connection reset"))));
    let failed = head_of(&mut stream).err().expect("b failed");
    assert_eq!(failed.code(), Code::Unavailable);
    assert_eq!(
        *channel.lost.borrow(),
        [1],
        "b, the server the redirect gave"
    );
}

#[test]
fn a_refused_or_other_failure_loses_no_server() {
    for (status, refused) in [
        (Status::unavailable("refused"), true),
        (Status::cancelled("gone"), false),
    ] {
        let a = Fake::default();
        let Setup {
            channel,
            mut stream,
        } = setup(&a, &[], 1024);
        a.set(|w| {
            w.head = Some(Err(status));
            w.refused = refused;
        });
        assert!(head_of(&mut stream).is_err());
        assert!(channel.lost.borrow().is_empty());
    }
}

#[test]
fn a_first_stream_that_fails_unanswered_loses_its_server() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[], 1024);
    a.set(|w| w.head = Some(Err(Status::unavailable("broken pipe"))));
    assert!(head_of(&mut stream).is_err());
    assert_eq!(*channel.lost.borrow(), [0]);
}

#[test]
fn headers_and_trailers_without_a_message_end_as_they_came() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[], 1024);
    a.respond(&[], status(Code::NotFound));
    head_of(&mut stream).expect("headers");
    assert!(data_of(&mut stream).is_none());
    assert!(data_of(&mut stream).is_none(), "and stays ended");
    assert_eq!(trailers_of(&mut stream), Some(status(Code::NotFound)));
    assert!(channel.followed.borrow().is_empty());
}

#[test]
fn a_target_that_redirects_after_headers_went_up_is_followed_again() {
    let (a, b, c) = (Fake::default(), Fake::default(), Fake::default());
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[&b, &c], 1024);
    stream.close_send();
    a.respond(&[], redirect("b:2"));
    b.trailers_only(redirect("c:3"));
    c.respond(&[b"m"], status(Code::Ok));
    head_of(&mut stream).expect("a's headers");
    assert_eq!(data_of(&mut stream).expect("data").expect("ok"), "m");
    assert_eq!(channel.followed.borrow().len(), 2);
    assert!(c.ended());
}

#[test]
fn a_target_out_of_reach_after_headers_fails_the_body() {
    let a = Fake::default();
    let Setup {
        channel: _channel,
        mut stream,
    } = setup(&a, &[], 1024);
    a.respond(&[], redirect("b:2"));
    head_of(&mut stream).expect("a's headers");
    let failed = data_of(&mut stream)
        .expect("an error")
        .expect_err("unreachable");
    assert_eq!(failed.code(), Code::Unavailable);
    let again = data_of(&mut stream).expect("an error").expect_err("still");
    assert_eq!(again.code(), Code::Unavailable);
    stream.release_capacity(1);
}

#[test]
fn a_lost_stream_without_its_channel_tells_no_one() {
    let a = Fake::default();
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[], 1024);
    drop(channel);
    a.set(|w| w.head = Some(Err(Status::unavailable("broken pipe"))));
    assert!(head_of(&mut stream).is_err());
}

/// After `a` redirects past its headers, with the target's open held.
fn held(limit: usize) -> (Fake, Fake, Rc<Channel>, Box<dyn CallStream>) {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel,
        mut stream,
    } = setup(&a, &[&b], limit);
    channel.hold.set(true);
    a.respond(&[], redirect("b:2"));
    head_of(&mut stream).expect("a's headers");
    let mut cx = Context::from_waker(Waker::noop());
    assert!(stream.poll_data(&mut cx, false).is_pending(), "opening");
    (a, b, channel, stream)
}

#[test]
fn what_is_sent_while_the_target_opens_waits_for_it() {
    let (_a, b, channel, mut stream) = held(1024);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(stream.poll_capacity(&mut cx, 1).is_pending());
    assert!(stream.poll_head(&mut cx, false).is_pending());
    stream.send_data(chunk(b"one")).expect("kept");
    stream.send_last_data(chunk(b"two")).expect("kept");
    stream.release_capacity(1);
    channel.hold.set(false);
    b.respond(&[b"m"], status(Code::Ok));
    assert_eq!(data_of(&mut stream).expect("data").expect("ok"), "m");
    assert_eq!(b.sent(), [&b"one"[..], b"two"]);
    assert!(b.ended());
}

#[test]
fn a_request_that_outgrows_the_buffer_while_the_target_opens_fails() {
    let (_a, _b, channel, mut stream) = held(4);
    stream
        .send_data(chunk(b"12345"))
        .expect_err("can't be sent whole");
    assert!(stream.send_last_data(chunk(b"x")).is_err());
    channel.hold.set(false);
    let failed = data_of(&mut stream).expect("an error").expect_err("failed");
    assert_eq!(failed.code(), Code::Unavailable);
}

#[test]
fn a_reset_while_the_target_opens_drops_the_open() {
    let (_a, b, channel, mut stream) = held(1024);
    stream.reset(Reset::Cancel);
    stream.reset(Reset::Cancel);
    channel.hold.set(false);
    let failed = data_of(&mut stream).expect("an error").expect_err("reset");
    assert_eq!(failed.code(), Code::Cancelled);
    assert!(b.0.borrow().resets.is_empty(), "never opened");
}

#[test]
fn a_last_message_the_answered_stream_refuses_is_kept() {
    let (a, b) = (Fake::default(), Fake::default());
    let Setup {
        channel: _channel,
        mut stream,
    } = setup(&a, &[&b], 1024);
    a.set(|w| w.closed_for_sending = true);
    stream.send_last_data(chunk(b"last")).expect("kept");
    a.trailers_only(redirect("b:2"));
    b.respond(&[b"m"], status(Code::Ok));
    head_of(&mut stream).expect("b's head");
    assert_eq!(b.sent(), [&b"last"[..]]);
    assert!(b.ended());
}

mod fail_over;
