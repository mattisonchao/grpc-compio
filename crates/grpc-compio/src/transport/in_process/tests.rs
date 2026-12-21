use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn bytes_flow_both_ways_with_backpressure_and_eof() {
    crate::rt::test(|| async {
        let (mut a, mut b) = duplex();
        let big = vec![7u8; PIPE_CAPACITY * 3];
        let writer = crate::rt::spawn(async move {
            a.write_all(&big).await.unwrap();
            a.shutdown().await.unwrap();
            a
        });
        let mut got = Vec::new();
        b.read_to_end(&mut got).await.unwrap();
        assert_eq!(got.len(), PIPE_CAPACITY * 3);
        let a = writer.await.unwrap();
        drop(a);
        assert!(b.write_all(b"x").await.is_err(), "the peer is gone");
    });
}

/// An empty write takes nothing and doesn't wait for room.
#[test]
fn an_empty_write_takes_nothing() {
    crate::rt::test(|| async {
        let (mut a, _b) = duplex();
        assert_eq!(a.write(b"").await.unwrap(), 0);
    });
}

/// The listener shows its queue's length; a stream, only its type.
#[test]
fn debug_shows_the_backlog_length() {
    let listener = InProcessListener::new();
    let stream = connect(listener.id()).unwrap();
    let shown = format!("{listener:?}");
    assert!(shown.contains("Backlog { queued: 1 }"), "{shown}");
    assert_eq!(format!("{stream:?}"), "DuplexStream { .. }");
}

#[test]
fn dialing_a_dropped_listener_is_refused() {
    let listener = InProcessListener::new();
    let id = listener.id();
    assert!(connect(id).is_ok());
    drop(listener);
    let err = connect(id).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
}
