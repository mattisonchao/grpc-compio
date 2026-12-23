//! The exchange's state on its own: what hyper gets of the call's response,
//! and what the call hears of hyper. The request body (hyper's `Incoming`)
//! has no constructor outside hyper, so its paths run on the wire, in the
//! server's tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

use http::{HeaderValue, StatusCode};

use super::*;

/// Counts its wakes.
#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn waker() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count::default());
    (count.clone(), Waker::from(count))
}

fn wakes(count: &Count) -> usize {
    count.0.load(Ordering::Relaxed)
}

/// A stream for a request with `method` whose body has already ended, in
/// flight on `exchanges`.
fn exchange_on(method: &Method, exchanges: &Exchanges) -> (ResponseFuture, H1ServerStream) {
    let state = Rc::new(RefCell::new(State::default()));
    let stream = H1ServerStream {
        state: state.clone(),
        body: None,
        exchanges: exchanges.clone(),
        head_only: method == Method::HEAD,
    };
    (ResponseFuture(state, Some(exchanges.start())), stream)
}

fn exchange(method: &Method) -> (ResponseFuture, H1ServerStream) {
    exchange_on(method, &Exchanges::default())
}

fn noop() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

/// The head hyper gets, once there is one.
fn head(response: &mut ResponseFuture) -> Poll<Result<Response<H1Body>, Aborted>> {
    Pin::new(response).poll(&mut noop())
}

/// The body's frames until it waits or ends, and whether it ended.
fn frames(body: &mut H1Body) -> (Vec<u8>, Option<bool>) {
    let mut data = Vec::new();
    loop {
        match Pin::new(&mut *body).poll_frame(&mut noop()) {
            Poll::Ready(Some(Ok(frame))) => {
                data.extend_from_slice(&frame.into_data().expect("only data"));
            }
            Poll::Ready(Some(Err(Aborted))) => return (data, Some(false)),
            Poll::Ready(None) => return (data, Some(true)),
            Poll::Pending => return (data, None),
        }
    }
}

#[test]
fn a_streamed_response_goes_to_hyper_without_framing_headers() {
    let (mut response, mut stream) = exchange(&Method::POST);
    assert!(head(&mut response).is_pending());
    // Nothing goes before the head.
    assert_eq!(
        stream.send_data(Chunk::raw(Bytes::from_static(b"x"))),
        Err(StreamGone)
    );
    assert_eq!(stream.finish_body(), Err(StreamGone));
    let mut sent = Response::new(());
    for (name, value) in [
        ("content-type", "application/grpc-web"),
        ("content-length", "9"),
        ("transfer-encoding", "chunked"),
        ("connection", "close"),
    ] {
        sent.headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    stream.send_headers(sent, false).unwrap();
    assert_eq!(
        stream.send_headers(Response::new(()), false),
        Err(StreamGone)
    );
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    assert_eq!(got.headers().len(), 1);
    let mut body = got.into_body();
    assert_eq!(body.size_hint().exact(), None);
    stream
        .send_data(Chunk::raw(Bytes::from_static(b"hello")))
        .unwrap();
    stream.send_data(Chunk::raw(Bytes::new())).unwrap();
    assert!(!body.is_end_stream());
    assert_eq!(frames(&mut body), (b"hello".to_vec(), None));
    stream.send_trailers(HeaderMap::new()).unwrap();
    assert_eq!(stream.finish_body(), Err(StreamGone));
    assert!(body.is_end_stream());
    assert_eq!(frames(&mut body), (Vec::new(), Some(true)));
    // All of it went: the call hears nothing.
    drop(body);
    drop(response);
    assert!(stream.poll_reset(&mut noop()).is_pending());
}

#[test]
fn a_known_body_has_its_exact_length() {
    let (mut response, mut stream) = exchange(&Method::GET);
    stream
        .send_response(Response::new(()), Bytes::from_static(b"pong"), false)
        .unwrap();
    assert_eq!(
        stream.send_response(Response::new(()), Bytes::new(), false),
        Err(StreamGone)
    );
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    assert!(got.headers().is_empty());
    let mut body = got.into_body();
    assert_eq!(body.size_hint().exact(), Some(4));
    assert_eq!(frames(&mut body), (b"pong".to_vec(), Some(true)));

    // A whole head, as for a trailers-only answer: an empty known body.
    let (mut response, mut stream) = exchange(&Method::POST);
    stream.send_headers(Response::new(()), true).unwrap();
    let mut cx = noop();
    assert!(matches!(
        stream.poll_capacity(&mut cx, 1),
        Poll::Ready(Err(StreamGone))
    ));
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    let body = got.into_body();
    assert_eq!(body.size_hint().exact(), Some(0));
    assert!(body.is_end_stream());
}

/// The answer to a `HEAD` says its length in the head, as hyper writes
/// none for a body it doesn't send; 1xx, 204 and 304 say none.
#[test]
fn a_head_only_answer_says_its_length() {
    let length = |response: &mut ResponseFuture| {
        let Poll::Ready(Ok(got)) = head(response) else {
            panic!("the head is out");
        };
        let length = got.headers().get("content-length").cloned();
        let mut body = got.into_body();
        assert_eq!(frames(&mut body), (Vec::new(), Some(true)));
        length
    };
    let (mut response, mut stream) = exchange(&Method::HEAD);
    stream
        .send_response(Response::new(()), Bytes::from_static(b"pong"), false)
        .unwrap();
    assert_eq!(length(&mut response), Some(HeaderValue::from(4)));

    let (mut response, mut stream) = exchange(&Method::GET);
    let mut sized = Response::new(());
    sized
        .headers_mut()
        .insert("content-length", HeaderValue::from(1234));
    stream.send_response(sized, Bytes::new(), true).unwrap();
    assert_eq!(length(&mut response), Some(HeaderValue::from(1234)));

    let (mut response, mut stream) = exchange(&Method::HEAD);
    let mut no_content = Response::new(());
    *no_content.status_mut() = StatusCode::NO_CONTENT;
    stream
        .send_response(no_content, Bytes::from_static(b"x"), false)
        .unwrap();
    assert_eq!(length(&mut response), None);

    // A call answering `HEAD`: what it sends after the head stays back,
    // and hyper dropping the body doesn't reset it.
    let (mut response, mut stream) = exchange(&Method::HEAD);
    stream.send_headers(Response::new(()), false).unwrap();
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    drop(got);
    stream
        .send_data(Chunk::raw(Bytes::from_static(b"hello")))
        .unwrap();
    assert!(stream.poll_reset(&mut noop()).is_pending());
    stream.finish_body().unwrap();
}

#[test]
fn sends_wait_while_too_much_is_queued() {
    let (mut response, mut stream) = exchange(&Method::POST);
    stream.send_headers(Response::new(()), false).unwrap();
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    let mut body = got.into_body();
    let (count, call) = waker();
    let mut cx = Context::from_waker(&call);
    let big = Bytes::from(vec![b'x'; MAX_QUEUED_RESPONSE]);
    assert!(matches!(
        stream.poll_capacity(&mut cx, big.len()),
        Poll::Ready(Ok(()))
    ));
    stream.send_data(Chunk::raw(big)).unwrap();
    assert!(stream.poll_capacity(&mut cx, 1).is_pending());
    let (data, ended) = frames(&mut body);
    assert_eq!((data.len(), ended), (MAX_QUEUED_RESPONSE, None));
    assert_eq!(wakes(&count), 1);
    assert!(matches!(
        stream.poll_capacity(&mut cx, 1),
        Poll::Ready(Ok(()))
    ));
    // hyper waits for the call, and hears when it sends.
    let (conn_count, conn) = waker();
    assert!(
        Pin::new(&mut body)
            .poll_frame(&mut Context::from_waker(&conn))
            .is_pending()
    );
    stream.finish_body().unwrap();
    assert_eq!(wakes(&conn_count), 1);
}

/// HTTP/1.1 has no stream resets: a reset fails hyper's response, before
/// or after its head, so the connection closes.
#[test]
fn a_reset_fails_the_response() {
    let (mut response, mut stream) = exchange(&Method::POST);
    let (count, conn) = waker();
    assert!(
        Pin::new(&mut response)
            .poll(&mut Context::from_waker(&conn))
            .is_pending()
    );
    stream.reset(8);
    assert_eq!(wakes(&count), 1);
    assert!(matches!(head(&mut response), Poll::Ready(Err(Aborted))));
    assert_eq!(Aborted.to_string(), "the call reset its stream");

    let (mut response, mut stream) = exchange(&Method::POST);
    stream.send_headers(Response::new(()), false).unwrap();
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    let mut body = got.into_body();
    stream.reset(8);
    assert_eq!(frames(&mut body), (Vec::new(), Some(false)));
    assert_eq!(stream.finish_body(), Err(StreamGone));
}

/// A call that ends without finishing its response fails it, as a reset
/// does.
#[test]
fn a_dropped_call_fails_the_response() {
    let (mut response, mut stream) = exchange(&Method::POST);
    stream.send_headers(Response::new(()), false).unwrap();
    drop(stream);
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    assert_eq!(frames(&mut got.into_body()), (Vec::new(), Some(false)));
}

/// hyper dropping the response before it is all out is the client gone:
/// the call sees a reset, and can send nothing more.
#[test]
fn a_lost_response_resets_the_call() {
    // Before the head.
    let (response, mut stream) = exchange(&Method::POST);
    let (count, call) = waker();
    let mut cx = Context::from_waker(&call);
    assert!(stream.poll_reset(&mut cx).is_pending());
    drop(response);
    assert_eq!(wakes(&count), 1);
    assert!(stream.poll_reset(&mut cx).is_ready());
    assert_eq!(stream.poll_data(&mut cx), Poll::Ready(None));
    assert_eq!(
        stream.send_headers(Response::new(()), false),
        Err(StreamGone)
    );
    assert_eq!(
        stream.send_response(Response::new(()), Bytes::new(), false),
        Err(StreamGone)
    );

    // With the head sent but not taken.
    let (response, mut stream) = exchange(&Method::POST);
    stream.send_headers(Response::new(()), false).unwrap();
    drop(response);
    assert!(stream.poll_reset(&mut noop()).is_ready());

    // Mid-body.
    let (mut response, mut stream) = exchange(&Method::POST);
    stream.send_headers(Response::new(()), false).unwrap();
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    drop(got);
    drop(response);
    assert!(stream.poll_reset(&mut noop()).is_ready());
    assert!(matches!(
        stream.poll_capacity(&mut noop(), 1),
        Poll::Ready(Err(StreamGone))
    ));
    assert_eq!(
        stream.send_data(Chunk::raw(Bytes::from_static(b"x"))),
        Err(StreamGone)
    );
    assert_eq!(stream.finish_body(), Err(StreamGone));
    // Gone wins over the window: the call isn't left waiting.
    stream.release_capacity(1);
}

/// A request is in flight from its head until hyper is done with its
/// response, or drops it unanswered.
#[test]
fn a_request_is_in_flight_until_hyper_is_done_with_it() {
    let exchanges = Exchanges::default();
    let (mut response, mut stream) = exchange_on(&Method::GET, &exchanges);
    assert!(exchanges.in_flight());
    stream
        .send_response(Response::new(()), Bytes::from_static(b"pong"), false)
        .unwrap();
    let Poll::Ready(Ok(got)) = head(&mut response) else {
        panic!("the head is out");
    };
    drop(response);
    // hyper still has the body.
    assert!(exchanges.in_flight());
    drop(got);
    assert!(!exchanges.in_flight());

    let (response, _stream) = exchange_on(&Method::GET, &exchanges);
    assert!(exchanges.in_flight());
    drop(response);
    assert!(!exchanges.in_flight());
}
