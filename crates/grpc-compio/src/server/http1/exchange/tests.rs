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

/// What the connection task would write next.
fn written(exchange: &Exchange) -> (Vec<u8>, Option<bool>) {
    let mut cx = Context::from_waker(Waker::noop());
    let mut taken = Vec::new();
    let finished = match exchange.poll_response(&mut cx, &mut taken) {
        Poll::Ready(finished) => Some(finished),
        Poll::Pending => None,
    };
    (taken.concat(), finished)
}

#[test]
fn carries_the_request_body_and_its_window() {
    let (exchange, mut stream) = pair(Version::HTTP_11, false);
    let (count, call) = waker();
    let mut cx = Context::from_waker(&call);
    assert!(stream.poll_data(&mut cx).is_pending());
    exchange.push_body(Bytes::from_static(b"abcd"));
    assert_eq!(wakes(&count), 1);

    let (conn_count, conn) = waker();
    let mut conn_cx = Context::from_waker(&conn);
    assert!(exchange.poll_room(&mut conn_cx, 8).is_ready());
    assert!(exchange.poll_room(&mut conn_cx, 4).is_pending());
    assert_eq!(
        stream.poll_data(&mut cx),
        Poll::Ready(Some(Ok(Bytes::from_static(b"abcd"))))
    );
    stream.release_capacity(4);
    assert_eq!(wakes(&conn_count), 1);
    assert!(exchange.poll_room(&mut conn_cx, 4).is_ready());
    // More given back than held is harmless.
    stream.release_capacity(100);

    exchange.end_body();
    assert_eq!(stream.poll_data(&mut cx), Poll::Ready(None));
}

/// HTTP/1.1 has no stream resets: a reset aborts the exchange, so the
/// connection closes, and the call can send nothing more.
#[test]
fn a_reset_aborts_the_exchange() {
    let (exchange, mut stream) = pair(Version::HTTP_11, false);
    let (count, connection) = waker();
    let mut cx = Context::from_waker(&connection);
    assert!(!exchange.aborted());
    assert!(exchange.poll_room(&mut cx, 0).is_pending());
    stream.send_headers(Response::new(()), false).unwrap();
    stream.reset(8);
    assert!(exchange.aborted());
    assert!(wakes(&count) >= 1);
    assert_eq!(stream.finish_body(), Err(StreamGone));
}

#[test]
fn a_lost_connection_resets_the_call() {
    let (exchange, mut stream) = pair(Version::HTTP_11, false);
    let (count, call) = waker();
    let mut cx = Context::from_waker(&call);
    assert!(stream.poll_reset(&mut cx).is_pending());
    exchange.gone();
    assert_eq!(wakes(&count), 1);
    assert!(stream.poll_reset(&mut cx).is_ready());
    assert_eq!(
        stream.poll_data(&mut cx),
        Poll::Ready(Some(Err(StreamGone)))
    );
    assert_eq!(
        stream.send_headers(Response::new(()), false),
        Err(StreamGone)
    );
    assert!(matches!(
        stream.poll_capacity(&mut cx, 1),
        Poll::Ready(Err(StreamGone))
    ));
    assert_eq!(
        stream.send_data(Chunk::raw(Bytes::from_static(b"x"))),
        Err(StreamGone)
    );
    assert_eq!(stream.finish_body(), Err(StreamGone));
}

#[test]
fn writes_a_chunked_response_with_trailers() {
    let (exchange, mut stream) = pair(Version::HTTP_11, false);
    assert_eq!(written(&exchange), (Vec::new(), None));
    // Nothing goes before the head.
    assert_eq!(
        stream.send_data(Chunk::raw(Bytes::from_static(b"x"))),
        Err(StreamGone)
    );
    assert_eq!(stream.finish_body(), Err(StreamGone));

    let mut head = Response::new(());
    head.headers_mut().insert(
        "content-type",
        HeaderValue::from_static("application/grpc-web"),
    );
    stream.send_headers(head, false).unwrap();
    assert_eq!(
        stream.send_headers(Response::new(()), false),
        Err(StreamGone)
    );
    stream
        .send_data(Chunk::raw(Bytes::from_static(b"hello")))
        .unwrap();
    // An empty chunk would end the body: it is skipped.
    stream.send_data(Chunk::raw(Bytes::new())).unwrap();
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    stream.send_trailers(trailers).unwrap();
    assert_eq!(stream.finish_body(), Err(StreamGone));
    let (bytes, finished) = written(&exchange);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        "HTTP/1.1 200 OK\r\ncontent-type: application/grpc-web\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\ngrpc-status: 0\r\n\r\n"
    );
    assert_eq!(finished, Some(true));
    assert!(!exchange.closes());
    // Ended stays ended.
    assert_eq!(written(&exchange), (Vec::new(), Some(true)));
}

#[test]
fn an_http10_client_gets_a_body_until_close() {
    let (exchange, mut stream) = pair(Version::HTTP_10, true);
    stream.send_headers(Response::new(()), false).unwrap();
    stream
        .send_data(Chunk::raw(Bytes::from_static(b"data")))
        .unwrap();
    stream.finish_body().unwrap();
    let (bytes, finished) = written(&exchange);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        "HTTP/1.1 200 OK\r\nconnection: close\r\n\r\ndata"
    );
    assert_eq!(finished, Some(true));
    assert!(exchange.closes());
    let (exchange, mut stream) = pair(Version::HTTP_10, false);
    stream.send_headers(Response::new(()), false).unwrap();
    // Without `connection: close`, the framing still closes it.
    assert!(exchange.closes());
}

#[test]
fn a_whole_response_in_its_head_and_a_closing_server() {
    let (exchange, mut stream) = pair(Version::HTTP_11, false);
    exchange.close_after();
    let mut head = Response::new(());
    *head.status_mut() = StatusCode::HTTP_VERSION_NOT_SUPPORTED;
    stream.send_headers(head, true).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        stream.poll_capacity(&mut cx, 1),
        Poll::Ready(Err(StreamGone))
    ));
    assert_eq!(stream.send_trailers(HeaderMap::new()), Err(StreamGone));
    let (bytes, finished) = written(&exchange);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        "HTTP/1.1 505 HTTP Version Not Supported\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    );
    assert_eq!(finished, Some(true));
    assert!(exchange.closes());
}

#[test]
fn sends_wait_while_too_much_is_queued() {
    let (exchange, mut stream) = pair(Version::HTTP_11, false);
    stream.send_headers(Response::new(()), false).unwrap();
    let (count, call) = waker();
    let mut cx = Context::from_waker(&call);
    let big = Bytes::from(vec![b'x'; MAX_QUEUED_RESPONSE]);
    assert!(matches!(
        stream.poll_capacity(&mut cx, big.len()),
        Poll::Ready(Ok(()))
    ));
    stream.send_data(Chunk::raw(big)).unwrap();
    assert!(stream.poll_capacity(&mut cx, 1).is_pending());
    let (bytes, finished) = written(&exchange);
    assert!(bytes.len() > MAX_QUEUED_RESPONSE);
    assert_eq!(finished, Some(false));
    assert_eq!(wakes(&count), 1);
    assert!(matches!(
        stream.poll_capacity(&mut cx, 1),
        Poll::Ready(Ok(()))
    ));
    // With nothing queued, the connection task waits for the call.
    let (conn_count, conn) = waker();
    let mut conn_cx = Context::from_waker(&conn);
    assert!(
        exchange
            .poll_response(&mut conn_cx, &mut Vec::new())
            .is_pending()
    );
    stream.finish_body().unwrap();
    assert_eq!(wakes(&conn_count), 1);
}

#[test]
fn nothing_empty_is_queued() {
    let mut state = State::default();
    state.push_out(Bytes::new());
    assert!(state.out.is_empty());
    assert_eq!(state.queued, 0);
}
