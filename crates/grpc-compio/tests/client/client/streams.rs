//! Resolver feeds, and bidi calls that answer before their first message or before the request ends.

use super::*;

/// A request stream fed after the call has started: messages are pushed by
/// the test once `streaming()` has returned.
#[derive(Clone, Default)]
struct Feed(Rc<std::cell::RefCell<FeedState>>);

/// Queued messages, whether the feed is closed, and the waiting reader.
type FeedState = (
    std::collections::VecDeque<Num>,
    bool,
    Option<std::task::Waker>,
);

impl Feed {
    fn push(&self, n: Num) {
        let mut s = self.0.borrow_mut();
        s.0.push_back(n);
        if let Some(w) = s.2.take() {
            w.wake();
        }
    }

    fn close(&self) {
        let mut s = self.0.borrow_mut();
        s.1 = true;
        if let Some(w) = s.2.take() {
            w.wake();
        }
    }

    fn stream(&self) -> impl futures_util::Stream<Item = Num> + 'static {
        let feed = self.clone();
        futures_util::stream::poll_fn(move |cx| {
            let mut s = feed.0.borrow_mut();
            if let Some(n) = s.0.pop_front() {
                return std::task::Poll::Ready(Some(n));
            }
            if s.1 {
                return std::task::Poll::Ready(None);
            }
            s.2 = Some(cx.waker().clone());
            std::task::Poll::Pending
        })
    }
}

#[test]
fn bidi_call_returns_before_the_first_message() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let feed = Feed::default();
        // Nothing has been sent yet: the call must still return, because the
        // server sends its headers as soon as the handler returns.
        let resp = c
            .streaming(
                Request::new(feed.stream()),
                "/test.Svc/Double",
                Codec::default(),
            )
            .await
            .unwrap();
        let mut s = resp.into_inner();
        for i in 1..=5 {
            feed.push(num(i));
            assert_eq!(s.message().await.unwrap().unwrap().value, i * 2);
        }
        feed.close();
        assert!(s.message().await.unwrap().is_none());
        server.shutdown().await;
    });
}

/// A server that answers a bidi call before the request has ended ends the
/// call. The task sending the request stops then, and drops the caller's
/// request stream, even while the caller still holds the response stream
/// and the request stream has nothing to send.
#[test]
fn an_answer_before_the_end_of_the_request_stops_an_idle_sender() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let dropped = Rc::new(Cell::new(false));
        let guard = Guard(dropped.clone());
        let rest = futures_util::stream::pending::<Num>().map(move |n| {
            let _guard = &guard;
            n
        });
        let input = futures_util::stream::once(async { num(7) }).chain(rest);
        let resp = c
            .streaming(Request::new(input), "/test.Svc/First", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().map(|n| n.value), Some(7));
        assert!(s.message().await.unwrap().is_none());
        for _ in 0..100 {
            if dropped.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.get(), "the request stream is dropped");
        let resp = c
            .unary(Request::new(num(3)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 3);
        drop(s);
        server.shutdown().await;
    });
}
