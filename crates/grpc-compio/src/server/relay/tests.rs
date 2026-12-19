use std::cell::RefCell;
use std::rc::Rc;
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
    seen: Vec<Seen>,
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

    fn reset(&self) {
        let mut s = self.0.borrow_mut();
        s.reset = true;
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }

    fn seen(&self) -> Vec<Seen> {
        self.0.borrow().seen.clone()
    }
}

impl ServerStream for Fake {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        let mut s = self.0.borrow_mut();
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
        self.0.borrow_mut().seen.push(Seen::Headers(end));
        Ok(())
    }

    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamGone>> {
        if self.0.borrow().reset {
            return Poll::Ready(Err(StreamGone));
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
}

async fn data(stream: &mut RelayedStream) -> Option<Result<Bytes, StreamGone>> {
    poll_fn(|cx| stream.poll_data(cx)).await
}

#[test]
fn relays_a_call_both_ways() {
    rt::test(|| async {
        let fake = Fake::default();
        let (mut owner, end) = pair();
        let relaying = rt::spawn(run(end, fake.clone()));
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
        let relaying = rt::spawn(run(end, fake.clone()));
        fake.reset();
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
        let relaying = rt::spawn(run(end, fake.clone()));
        poll_fn(|cx| owner.poll_capacity(cx, 10)).await.unwrap();
        drop(owner);
        relaying.await.unwrap();
        assert_eq!(fake.seen(), [Seen::Data(OUTBOUND_LIMIT + 5)]);
    });
}
