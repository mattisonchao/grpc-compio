//! A TCP stream's bytes put back: looked at before the socket's own, put
//! back twice in order, and keeping the socket on its core.

use std::future::poll_fn;

use bytes::Bytes;

use super::{TcpListener, TcpStream};

/// A connected pair: the dialing end and the accepted end.
async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let accept = super::spawn(async move { listener.accept().await.unwrap().0 });
    let dialed = TcpStream::connect(addr).await.unwrap();
    (dialed, accept.await.unwrap())
}

/// Bytes put back come first, the later ones before the earlier, and a
/// look takes only what it says.
#[test]
fn bytes_put_back_are_looked_at_first() {
    super::test(|| async {
        let (_dialed, mut accepted) = pair().await;
        accepted.unread(Bytes::new());
        accepted.unread(Bytes::from_static(b"cd"));
        accepted.unread(Bytes::from_static(b"ab"));
        let seen = poll_fn(|cx| accepted.poll_look(cx, |bytes| (1, bytes.to_vec())))
            .await
            .unwrap();
        assert_eq!(seen, b"abcd");
        let seen = poll_fn(|cx| accepted.poll_look(cx, |bytes| (3, bytes.to_vec())))
            .await
            .unwrap();
        assert_eq!(seen, b"bcd");
    });
}

/// A stream with bytes put back can't leave its core: they would be lost.
#[cfg(not(compio_sim))]
#[test]
fn a_stream_with_bytes_put_back_stays() {
    super::test(|| async {
        let (_dialed, mut accepted) = pair().await;
        accepted.unread(Bytes::from_static(b"x"));
        let err = accepted.into_std().await.unwrap_err();
        assert_eq!(err.to_string(), "the stream has bytes put back");
    });
}
