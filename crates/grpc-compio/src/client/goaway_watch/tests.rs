use std::collections::VecDeque;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use tokio::io::{AsyncRead, ReadBuf};

use super::GoAwayWatch;
use crate::client::transport::EndSignal;

/// Hands out its pieces, one per read.
struct Pieces(VecDeque<Vec<u8>>);

impl AsyncRead for Pieces {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if let Some(piece) = self.0.pop_front() {
            buf.put_slice(&piece);
        }
        Poll::Ready(Ok(()))
    }
}

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn frame(ty: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut f = vec![
        (len >> 16) as u8,
        (len >> 8) as u8,
        len as u8,
        ty,
        0,
        0,
        0,
        0,
        0,
    ];
    f.extend_from_slice(payload);
    f
}

/// Reads every piece; returns the GOAWAY code seen, if any, and how many
/// times the waker registered on `ended` was woken.
fn read_all(pieces: Vec<Vec<u8>>) -> (Option<u32>, usize) {
    let ended = Rc::new(EndSignal::default());
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(ended.poll_set(&mut cx).is_pending());
    let n = pieces.len();
    let (mut watch, seen) = GoAwayWatch::new(Pieces(pieces.into()), ended.clone());
    let mut buf = [0u8; 64];
    for _ in 0..n {
        let mut read = ReadBuf::new(&mut buf);
        assert!(
            Pin::new(&mut watch)
                .poll_read(&mut cx, &mut read)
                .is_ready()
        );
        // The waker goes back after each wake, as the driver would.
        let _ = ended.poll_set(&mut cx);
    }
    (seen.get(), count.0.load(Ordering::SeqCst))
}

#[test]
fn a_goaway_split_across_reads_is_seen_once_with_its_code() {
    let settings = frame(0x4, &[]);
    // Last stream 1, ENHANCE_YOUR_CALM, debug data.
    let goaway = frame(0x7, &[0, 0, 0, 1, 0, 0, 0, 0xb, b'x', b'y']);
    let again = frame(0x7, &[0, 0, 0, 1, 0, 0, 0, 0]);
    let (head, rest) = goaway.split_at(5);
    let (middle, tail) = rest.split_at(10);
    let pieces = vec![
        settings,
        head.to_vec(),
        middle.to_vec(),
        tail.to_vec(),
        again,
    ];
    let (seen, wakes) = read_all(pieces);
    assert_eq!(seen, Some(0xb), "the first GOAWAY's code");
    assert_eq!(wakes, 1, "nudged once");
}

#[test]
fn other_frames_and_payload_bytes_are_not_a_goaway() {
    // A DATA frame whose payload looks like a GOAWAY, a PING, and a
    // GOAWAY too short to be one.
    let data = frame(0x0, &frame(0x7, &[0; 8]));
    let ping = frame(0x6, &[0; 8]);
    let short = frame(0x7, &[0; 4]);
    let (seen, wakes) = read_all(vec![data, ping, short]);
    assert_eq!(seen, None);
    assert_eq!(wakes, 0);
}
