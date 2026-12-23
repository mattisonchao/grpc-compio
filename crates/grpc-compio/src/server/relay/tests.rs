use std::cell::RefCell;
use std::pin::pin;
use std::rc::Rc;
use std::thread::ThreadId;
use std::time::Duration;

use super::*;
use crate::rt;

fn chunk(len: usize) -> Chunk {
    Chunk::new(Bytes::from(vec![7; len])).unwrap()
}

#[test]
fn request_data_then_its_end() {
    let mut relay = Relay::default();
    assert!(relay.take_data().is_none());
    assert!(relay.wants_data());
    relay.push_data(Bytes::from_static(b"ab"));
    relay.push_data(Bytes::from_static(b"c"));
    relay.push_end(End::Done);
    assert!(!relay.wants_data());
    assert_eq!(relay.take_data().unwrap().unwrap().unwrap(), "ab");
    assert_eq!(relay.take_data().unwrap().unwrap().unwrap(), "c");
    assert!(relay.take_data().unwrap().is_none());
}

#[test]
fn a_failed_request_and_a_gone_stream() {
    let mut relay = Relay::default();
    relay.push_end(End::Failed);
    assert!(relay.take_data().unwrap().unwrap().is_err());
    let mut relay = Relay::default();
    relay.set_gone();
    assert!(relay.take_data().unwrap().unwrap().is_err());
    assert!(relay.send(Out::Trailers(HeaderMap::new())).is_err());
    assert!(relay.has_room(1).is_err());
}

#[test]
fn releases_add_up_until_taken() {
    let mut relay = Relay::default();
    relay.release(10);
    relay.release(5);
    assert_eq!(relay.take_release(), 15);
    assert_eq!(relay.take_release(), 0);
}

#[test]
fn response_bytes_are_bounded() {
    let mut relay = Relay::default();
    // Room always when nothing waits, even for an oversized message.
    assert!(relay.has_room(OUTBOUND_LIMIT * 2).unwrap());
    relay.send(Out::Data(chunk(OUTBOUND_LIMIT - 100))).unwrap();
    assert!(!relay.has_room(200).unwrap());
    assert!(relay.has_room(50).unwrap());
    assert!(matches!(relay.pop_out(), Some(Out::Data(_))));
    assert!(relay.has_room(200).unwrap());
}

#[test]
fn finished_once_the_owner_is_done_and_the_response_is_out() {
    let mut relay = Relay::default();
    relay.send(Out::Trailers(HeaderMap::new())).unwrap();
    relay.owner_dropped();
    assert!(!relay.finished());
    assert!(
        !relay.wants_data(),
        "no more reading for an owner that is done"
    );
    relay.pop_out();
    assert!(relay.finished());
    let mut relay = Relay::default();
    relay.send(Out::Data(chunk(1))).unwrap();
    relay.owner_dropped();
    relay.set_gone();
    assert!(relay.finished(), "nothing more to send on a gone stream");
}

/// What the real stream saw, in order.
#[derive(Debug, Clone, PartialEq)]
enum Seen {
    Headers(bool),
    Data(usize),
    Trailers,
    Released(usize),
    Reset(u32),
}

/// A real stream in memory: request pieces to read, and a log of what was
/// sent and released.
#[derive(Clone, Default)]
struct Fake(Rc<RefCell<FakeState>>);

#[derive(Default)]
struct FakeState {
    request: std::collections::VecDeque<Bytes>,
    request_ended: bool,
    reset: bool,
    /// The send window, when limited: a send waits until it fits.
    window: Option<usize>,
    seen: Vec<Seen>,
    /// The request read fails, as a reset mid-request does.
    request_fails: bool,
    /// Sends fail: the client is gone.
    sends_fail: bool,
    waker: Option<Waker>,
}

impl Fake {
    fn push(&self, data: &'static [u8]) {
        let mut s = self.0.borrow_mut();
        s.request.push_back(Bytes::from_static(data));
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }

    fn end(&self) {
        let mut s = self.0.borrow_mut();
        s.request_ended = true;
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }

    fn peer_reset(&self) {
        let mut s = self.0.borrow_mut();
        s.reset = true;
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }

    /// Limits the send window to `n` bytes.
    fn limit_window(&self, n: usize) {
        self.0.borrow_mut().window = Some(n);
    }

    /// Opens the send window by `n` bytes.
    fn grant(&self, n: usize) {
        let mut s = self.0.borrow_mut();
        *s.window.as_mut().expect("a limited window") += n;
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }

    /// The request pieces not read yet.
    fn unread(&self) -> usize {
        self.0.borrow().request.len()
    }

    fn seen(&self) -> Vec<Seen> {
        self.0.borrow().seen.clone()
    }
}

impl ServerStream for Fake {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        let mut s = self.0.borrow_mut();
        if s.request_fails {
            return Poll::Ready(Some(Err(StreamGone)));
        }
        if let Some(data) = s.request.pop_front() {
            return Poll::Ready(Some(Ok(data)));
        }
        if s.request_ended {
            return Poll::Ready(None);
        }
        s.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    fn release_capacity(&mut self, n: usize) {
        self.0.borrow_mut().seen.push(Seen::Released(n));
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut s = self.0.borrow_mut();
        if s.reset {
            return Poll::Ready(());
        }
        s.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    fn send_headers(&mut self, _head: Response<()>, end: bool) -> Result<(), StreamGone> {
        if self.0.borrow().sends_fail {
            return Err(StreamGone);
        }
        self.0.borrow_mut().seen.push(Seen::Headers(end));
        Ok(())
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        let mut state = self.0.borrow_mut();
        let s = &mut *state;
        if s.reset {
            return Poll::Ready(Err(StreamGone));
        }
        match &mut s.window {
            None => {}
            Some(window) if *window >= len => *window -= len,
            Some(_) => {
                s.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        Poll::Ready(Ok(()))
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        let len = bytes::Buf::remaining(&chunk);
        self.0.borrow_mut().seen.push(Seen::Data(len));
        Ok(())
    }

    fn send_trailers(&mut self, _trailers: HeaderMap) -> Result<(), StreamGone> {
        self.0.borrow_mut().seen.push(Seen::Trailers);
        Ok(())
    }

    fn reset(&mut self, code: u32) {
        self.0.borrow_mut().seen.push(Seen::Reset(code));
    }
}

async fn data(stream: &mut RelayedStream) -> Option<Result<Bytes, StreamGone>> {
    poll_fn(|cx| stream.poll_data(cx)).await
}

#[test]
fn relays_a_call_both_ways() {
    rt::test(|| async {
        let fake = Fake::default();
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        fake.push(b"hello");
        assert_eq!(data(&mut owner).await.unwrap().unwrap(), "hello");
        owner.release_capacity(5);
        fake.push(b"!");
        fake.end();
        assert_eq!(data(&mut owner).await.unwrap().unwrap(), "!");
        assert!(data(&mut owner).await.is_none());
        owner.send_headers(Response::new(()), false).unwrap();
        poll_fn(|cx| owner.poll_capacity(cx, 10)).await.unwrap();
        owner.send_data(chunk(10)).unwrap();
        owner.send_trailers(HeaderMap::new()).unwrap();
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends with the call")
            .unwrap();
        let seen = fake.seen();
        assert!(seen.contains(&Seen::Released(5)), "{seen:?}");
        let sent: Vec<_> = seen
            .into_iter()
            .filter(|s| !matches!(s, Seen::Released(_)))
            .collect();
        // Ten bytes of message after their five-byte prefix.
        assert_eq!(sent, [Seen::Headers(false), Seen::Data(15), Seen::Trailers]);
    });
}

#[test]
fn a_reset_reaches_the_owner() {
    rt::test(|| async {
        let fake = Fake::default();
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        fake.peer_reset();
        poll_fn(|cx| owner.poll_reset(cx)).await;
        assert!(owner.send_trailers(HeaderMap::new()).is_err());
        assert!(data(&mut owner).await.unwrap().is_err());
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends")
            .unwrap();
        assert!(!fake.seen().contains(&Seen::Trailers));
    });
}

/// The owner slot's reset reaches the real stream on the accepting slot,
/// with its code, and nothing goes out after it.
#[test]
fn the_owners_reset_reaches_the_stream() {
    rt::test(|| async {
        let fake = Fake::default();
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        owner.send_headers(Response::new(()), false).unwrap();
        owner.reset(8);
        assert!(owner.send_trailers(HeaderMap::new()).is_err());
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends")
            .unwrap();
        assert_eq!(fake.seen(), [Seen::Headers(false), Seen::Reset(8)]);
    });
}

#[test]
fn the_owner_waits_for_room() {
    rt::test(|| async {
        let fake = Fake::default();
        let (mut owner, end) = pair();
        // Nothing drains the relay yet: the second message waits for room.
        owner.send_data(chunk(OUTBOUND_LIMIT)).unwrap();
        let waiting = rt::timeout(
            Duration::from_millis(50),
            poll_fn(|cx| owner.poll_capacity(cx, 10)),
        )
        .await;
        assert!(waiting.is_err(), "no room while a window waits");
        let relaying = rt::spawn(run(end, fake.clone(), None));
        poll_fn(|cx| owner.poll_capacity(cx, 10)).await.unwrap();
        drop(owner);
        relaying.await.unwrap();
        assert_eq!(fake.seen(), [Seen::Data(OUTBOUND_LIMIT + 5)]);
    });
}

#[test]
fn a_response_far_past_the_bound_goes_out_as_the_window_opens() {
    rt::test(|| async {
        let fake = Fake::default();
        fake.limit_window(0);
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        let messages = 8;
        let sent_all = Rc::new(std::cell::Cell::new(false));
        let sending = {
            let sent_all = sent_all.clone();
            rt::spawn(async move {
                owner.send_headers(Response::new(()), false).unwrap();
                for _ in 0..messages {
                    poll_fn(|cx| owner.poll_capacity(cx, OUTBOUND_LIMIT))
                        .await
                        .unwrap();
                    owner.send_data(chunk(OUTBOUND_LIMIT)).unwrap();
                }
                owner.send_trailers(HeaderMap::new()).unwrap();
                sent_all.set(true);
            })
        };
        // Each message is its five-byte prefix and the limit.
        let total = messages * (OUTBOUND_LIMIT + 5);
        let step = 16 * 1024;
        let mut granted = 0;
        while granted < total / 2 {
            fake.grant(step);
            granted += step;
            rt::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            !sent_all.get(),
            "the owner sent everything with half the window: the relay held it all"
        );
        while granted < total {
            fake.grant(step);
            granted += step;
            rt::sleep(Duration::from_millis(1)).await;
        }
        rt::timeout(Duration::from_secs(5), sending)
            .await
            .expect("the owner gets room as the window opens")
            .unwrap();
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends with the call")
            .unwrap();
        let mut expected = vec![Seen::Headers(false)];
        expected.extend((0..messages).map(|_| Seen::Data(OUTBOUND_LIMIT + 5)));
        expected.push(Seen::Trailers);
        assert_eq!(fake.seen(), expected);
    });
}

#[test]
fn a_reset_wakes_an_owner_waiting_for_room() {
    rt::test(|| async {
        let fake = Fake::default();
        fake.limit_window(0);
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        owner.send_data(chunk(OUTBOUND_LIMIT)).unwrap();
        let waiting = rt::timeout(
            Duration::from_millis(50),
            poll_fn(|cx| owner.poll_capacity(cx, 10)),
        )
        .await;
        assert!(waiting.is_err(), "no room while the stream has no window");
        fake.peer_reset();
        let room = rt::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| owner.poll_capacity(cx, 10)),
        )
        .await
        .expect("the reset wakes the owner");
        assert!(room.is_err(), "the stream is gone");
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends")
            .unwrap();
        assert_eq!(fake.seen(), []);
    });
}

#[test]
fn a_reset_wakes_an_owner_waiting_for_request_data() {
    rt::test(|| async {
        let fake = Fake::default();
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        fake.push(b"first");
        assert_eq!(data(&mut owner).await.unwrap().unwrap(), "first");
        let reset = {
            let fake = fake.clone();
            rt::spawn(async move {
                rt::sleep(Duration::from_millis(20)).await;
                fake.peer_reset();
            })
        };
        let next = rt::timeout(Duration::from_secs(5), data(&mut owner))
            .await
            .expect("the reset wakes the owner");
        assert!(next.unwrap().is_err(), "the request failed");
        reset.await.unwrap();
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends")
            .unwrap();
    });
}

#[test]
fn the_relay_ends_when_the_owner_drops_mid_response() {
    rt::test(|| async {
        let fake = Fake::default();
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        owner.send_headers(Response::new(()), false).unwrap();
        owner.send_data(chunk(10)).unwrap();
        // No trailers, and the request never ends: dropping the real stream
        // then resets it.
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends once the owner is gone")
            .unwrap();
        assert_eq!(fake.seen(), [Seen::Headers(false), Seen::Data(15)]);
    });
}

#[test]
fn the_relay_stops_reading_once_the_owner_answered_early() {
    rt::test(|| async {
        let fake = Fake::default();
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        fake.push(b"first");
        assert_eq!(data(&mut owner).await.unwrap().unwrap(), "first");
        // The owner answers before the request ends, as a handler that
        // fails early does.
        owner.send_headers(Response::new(()), false).unwrap();
        owner.send_trailers(HeaderMap::new()).unwrap();
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends without the end of the request")
            .unwrap();
        fake.push(b"late");
        assert_eq!(fake.unread(), 1, "nothing reads for an owner that is done");
        assert_eq!(fake.seen(), [Seen::Headers(false), Seen::Trailers]);
    });
}

/// Request data that arrives once the owner is done is dropped.
#[test]
fn request_data_after_the_owner_is_done_is_dropped() {
    let mut relay = Relay::default();
    relay.owner_dropped();
    relay.push_data(Bytes::from_static(b"late"));
    relay.push_end(End::Done);
    assert!(relay.take_data().unwrap().is_none(), "only the end is left");
}

/// A request the real stream fails to read fails for the owner too.
#[test]
fn a_failed_request_read_reaches_the_owner() {
    rt::test(|| async {
        let fake = Fake::default();
        fake.0.borrow_mut().request_fails = true;
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        let read = rt::timeout(Duration::from_secs(5), data(&mut owner))
            .await
            .expect("the failure reaches the owner");
        assert!(read.unwrap().is_err(), "the request failed");
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends")
            .unwrap();
    });
}

/// A response the real stream refuses ends the relay: the stream is gone,
/// and the owner's next send fails.
#[test]
fn a_refused_send_makes_the_stream_gone() {
    rt::test(|| async {
        let fake = Fake::default();
        fake.0.borrow_mut().sends_fail = true;
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), None));
        owner.send_headers(Response::new(()), false).unwrap();
        rt::timeout(Duration::from_secs(5), poll_fn(|cx| owner.poll_reset(cx)))
            .await
            .expect("the owner hears the stream is gone");
        assert!(owner.send_trailers(HeaderMap::new()).is_err());
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends")
            .unwrap();
        assert_eq!(fake.seen(), []);
    });
}

#[test]
fn the_request_is_read_ahead_of_the_owner_at_most_the_limit() {
    let mut relay = Relay::default();
    let piece = INBOUND_LIMIT / 4;
    for _ in 0..4 {
        assert!(relay.wants_data(), "under the limit");
        relay.push_data(Bytes::from(vec![7; piece]));
    }
    assert!(!relay.wants_data(), "the owner hasn't given any of it back");
    assert_eq!(relay.queued(), INBOUND_LIMIT);
    // Taking it isn't enough: the owner gives it back as its handler does.
    let _ = relay.take_data();
    assert_eq!(relay.queued(), INBOUND_LIMIT - piece);
    assert!(!relay.wants_data());
    relay.release(piece);
    assert!(
        relay.wants_data(),
        "room again once the owner gives some back"
    );
    // Bytes released that never went through the relay (read before it,
    // for a router) don't make room past the limit.
    relay.release(10 * INBOUND_LIMIT);
    relay.push_data(Bytes::from(vec![7; INBOUND_LIMIT]));
    assert!(!relay.wants_data());
}

#[test]
fn a_larger_limit_for_a_larger_window() {
    let mut relay = Relay::default();
    relay.set_inbound_limit(4 * INBOUND_LIMIT);
    relay.push_data(Bytes::from(vec![7; 2 * INBOUND_LIMIT]));
    assert!(relay.wants_data());
    relay.set_inbound_limit(1);
    assert!(!relay.wants_data(), "never below the default");
    relay.release(2 * INBOUND_LIMIT);
    assert!(relay.wants_data());
}

#[test]
fn what_waits_for_the_owner_counts_on_the_budget() {
    use crate::server::LoadShed;
    use crate::server::load::SlotLoad;

    rt::test(|| async {
        let load = Rc::new(SlotLoad::new(LoadShed::new().max_buffered_bytes(1 << 20)));
        let fake = Fake::default();
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone(), load.hold(0)));
        fake.push(&[7; 100]);
        // The relay reads it ahead of the owner, and counts it.
        let counted = async {
            while load.buffered() != 100 {
                rt::sleep(Duration::from_millis(1)).await;
            }
        };
        rt::timeout(Duration::from_secs(5), counted)
            .await
            .expect("counted while it waits");
        assert_eq!(data(&mut owner).await.unwrap().unwrap().len(), 100);
        fake.end();
        assert!(data(&mut owner).await.is_none());
        drop(owner);
        rt::timeout(Duration::from_secs(5), relaying)
            .await
            .expect("the relay ends with the call")
            .unwrap();
        assert_eq!(load.buffered(), 0, "the owner took it");
    });
}

/// Records the thread that woke it.
#[derive(Default)]
struct WokenOn(Mutex<Option<ThreadId>>);

impl std::task::Wake for WokenOn {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.0.lock().expect("not poisoned") = Some(std::thread::current().id());
    }
}

impl WokenOn {
    /// The thread that woke it, waiting a while for the wake.
    async fn thread(&self) -> Option<ThreadId> {
        for _ in 0..10_000 {
            if let Some(thread) = *self.0.lock().expect("not poisoned") {
                return Some(thread);
            }
            rt::sleep(Duration::from_millis(1)).await;
        }
        None
    }
}

// The two ends of a relay run on two slots, so each wakes the other from
// its own thread. Those wakes go through the wake gate: the woken task is
// woken from its own thread, never through compio's bounded queue from the
// other (and never while that runtime is being dropped, or from a thread
// that panics).

#[test]
fn the_owner_wakes_the_relay_task_through_the_gate() {
    rt::test(|| async {
        let (mut owner, end) = pair();
        let mut relaying = pin!(run(end, Fake::default(), None));
        let woken_on = Arc::new(WokenOn::default());
        let waker = Waker::from(woken_on.clone());
        assert!(
            relaying
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending(),
            "nothing to relay yet",
        );
        std::thread::spawn(move || {
            owner.send_headers(Response::new(()), false).unwrap();
            owner
        })
        .join()
        .expect("the owner slot ran");
        assert_eq!(
            woken_on.thread().await,
            Some(std::thread::current().id()),
            "woken from the owner slot's thread, through compio's queue",
        );
    });
}

#[test]
fn the_relay_task_wakes_the_owner_through_the_gate() {
    rt::test(|| async {
        let (mut owner, end) = pair();
        let woken_on = Arc::new(WokenOn::default());
        let waker = Waker::from(woken_on.clone());
        assert!(
            owner
                .poll_data(&mut Context::from_waker(&waker))
                .is_pending(),
            "no request data yet",
        );
        std::thread::spawn(move || {
            let fake = Fake::default();
            fake.push(b"hello");
            let mut relaying = pin!(run(end, fake, None));
            let _ = relaying
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
        })
        .join()
        .expect("the accepting slot ran");
        assert_eq!(
            woken_on.thread().await,
            Some(std::thread::current().id()),
            "woken from the accepting slot's thread, through compio's queue",
        );
        drop(owner);
    });
}
