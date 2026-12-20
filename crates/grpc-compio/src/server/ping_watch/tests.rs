use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::*;

/// In-memory I/O: reads come in the chunks given, writes take at most
/// `max_write` bytes at a time.
struct Mem {
    reads: Vec<Vec<u8>>,
    written: Vec<u8>,
    max_write: usize,
}

impl AsyncRead for Mem {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.reads.is_empty() {
            let chunk = self.reads.remove(0);
            buf.put_slice(&chunk);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Mem {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = buf.len().min(self.max_write);
        self.written.extend_from_slice(&buf[..n]);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn mem(reads: Vec<Vec<u8>>, max_write: usize) -> Mem {
    Mem {
        reads,
        written: Vec::new(),
        max_write,
    }
}

fn frame(ty: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut out = vec![(len >> 16) as u8, (len >> 8) as u8, len as u8, ty, flags];
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn goaway(code: u32) -> Vec<u8> {
    let mut payload = 5u32.to_be_bytes().to_vec();
    payload.extend_from_slice(&code.to_be_bytes());
    frame(GOAWAY, 0, 0, &payload)
}

fn cx() -> Context<'static> {
    Context::from_waker(futures_util::task::noop_waker_ref())
}

fn read_all(watch: &mut PingWatch<Mem>) {
    let mut cx = cx();
    let mut storage = [0u8; 256];
    while !watch.io.reads.is_empty() {
        let mut buf = ReadBuf::new(&mut storage);
        let ready = Pin::new(&mut *watch).poll_read(&mut cx, &mut buf);
        assert!(matches!(ready, Poll::Ready(Ok(()))));
    }
}

/// Writes all of `bytes` as h2 would: again and again until taken.
fn write_all(watch: &mut PingWatch<Mem>, mut bytes: &[u8]) {
    let mut cx = cx();
    while !bytes.is_empty() {
        match Pin::new(&mut *watch).poll_write(&mut cx, bytes) {
            Poll::Ready(Ok(n)) => bytes = &bytes[n..],
            other => panic!("write: {other:?}"),
        }
    }
    assert!(Pin::new(&mut *watch).poll_flush(&mut cx).is_ready());
}

#[test]
fn counts_the_clients_pings_not_its_acks() {
    let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    bytes.extend(frame(0x4, 0, 0, &[]));
    bytes.extend(frame(PING, 0, 0, &[1; 8]));
    bytes.extend(frame(PING, ACK, 0, &[2; 8]));
    bytes.extend(frame(HEADERS, 0x4, 1, &[0x82; 20]));
    bytes.extend(frame(PING, 0, 0, &[3; 8]));
    // Every split of the stream into reads counts the same.
    for size in [1, 2, 5, 9, 17, 23, 24, 25, bytes.len()] {
        let reads = bytes.chunks(size).map(<[u8]>::to_vec).collect();
        let (mut watch, seen) = PingWatch::new(mem(reads, usize::MAX));
        read_all(&mut watch);
        assert_eq!(seen.pings(), 2, "reads of {size}");
    }
}

#[test]
fn counts_the_headers_and_data_sent_and_passes_them_on() {
    let mut bytes = frame(0x4, 0, 0, &[0; 6]);
    bytes.extend(frame(HEADERS, 0x4, 1, &[0x88; 3]));
    bytes.extend(frame(DATA, 0, 1, &[7; 40]));
    bytes.extend(frame(PING, ACK, 0, &[1; 8]));
    bytes.extend(frame(HEADERS, 0x5, 1, &[0x40; 12]));
    for max_write in [1, 3, 9, 10, 64, usize::MAX] {
        let (mut watch, seen) = PingWatch::new(mem(Vec::new(), max_write));
        write_all(&mut watch, &bytes);
        assert_eq!(seen.sent(), 3, "writes of {max_write}");
        assert_eq!(watch.io.written, bytes);
    }
}

#[test]
fn calm_goaway_says_too_many_pings() {
    let before = frame(DATA, 0, 1, &[7; 30]);
    let after = frame(0x4, 0x1, 0, &[]);
    let mut expected = before.clone();
    let len = 8 + TOO_MANY_PINGS.len();
    expected.extend([(len >> 16) as u8, (len >> 8) as u8, len as u8, GOAWAY, 0]);
    expected.extend(0u32.to_be_bytes());
    expected.extend(5u32.to_be_bytes());
    expected.extend(ENHANCE_YOUR_CALM.to_be_bytes());
    expected.extend(TOO_MANY_PINGS);
    expected.extend(&after);
    for max_write in 1..=40 {
        let (mut watch, seen) = PingWatch::new(mem(Vec::new(), max_write));
        // Asked for in the middle of a frame.
        write_all(&mut watch, &before[..13]);
        seen.calm();
        write_all(&mut watch, &before[13..]);
        write_all(&mut watch, &goaway(ENHANCE_YOUR_CALM));
        write_all(&mut watch, &after);
        assert_eq!(watch.io.written, expected, "writes of {max_write}");
        assert!(!seen.calm.get(), "done once rewritten");
    }
}

#[test]
fn other_goaways_go_as_they_are() {
    let (mut watch, seen) = PingWatch::new(mem(Vec::new(), usize::MAX));
    seen.calm();
    let no_error = goaway(0);
    write_all(&mut watch, &no_error);
    assert_eq!(watch.io.written, no_error);
    assert!(seen.calm.get(), "still waiting for the calm one");
    // Not asked: a calm GOAWAY goes as it is.
    let (mut watch, _) = PingWatch::new(mem(Vec::new(), usize::MAX));
    write_all(&mut watch, &goaway(ENHANCE_YOUR_CALM));
    assert_eq!(watch.io.written, goaway(ENHANCE_YOUR_CALM));
}

/// Once a calm GOAWAY is asked for, another frame starting at a boundary is
/// held for its header, then goes as it is.
#[test]
fn other_frames_go_as_they_are_while_a_calm_goaway_waits() {
    let data = frame(DATA, 0, 1, &[7; 12]);
    for max_write in [1, 4, 9, usize::MAX] {
        let (mut watch, seen) = PingWatch::new(mem(Vec::new(), max_write));
        seen.calm();
        write_all(&mut watch, &data);
        assert_eq!(watch.io.written, data, "writes of {max_write}");
        assert_eq!(seen.sent(), 1, "counted once");
        assert!(seen.calm.get(), "still waiting for the calm one");
    }
}

/// A calm GOAWAY asked for in the middle of a frame header: the frame goes
/// through to its end, its header completed from what comes next, however
/// it is split.
#[test]
fn calm_asked_for_in_a_frame_header() {
    let data = frame(DATA, 0, 1, &[7; 12]);
    let mut expected = data.clone();
    let len = 8 + TOO_MANY_PINGS.len();
    expected.extend([(len >> 16) as u8, (len >> 8) as u8, len as u8, GOAWAY, 0]);
    expected.extend(0u32.to_be_bytes());
    expected.extend(5u32.to_be_bytes());
    expected.extend(ENHANCE_YOUR_CALM.to_be_bytes());
    expected.extend(TOO_MANY_PINGS);
    let (mut watch, seen) = PingWatch::new(mem(Vec::new(), usize::MAX));
    write_all(&mut watch, &data[..2]);
    seen.calm();
    // Two more header bytes: still no whole header to find the end by.
    write_all(&mut watch, &data[2..4]);
    write_all(&mut watch, &data[4..]);
    write_all(&mut watch, &goaway(ENHANCE_YOUR_CALM));
    assert_eq!(watch.io.written, expected);
}

/// A socket that takes no bytes of a rewritten GOAWAY fails the write.
#[test]
fn a_rewritten_goaway_the_socket_takes_none_of_fails() {
    let (mut watch, seen) = PingWatch::new(mem(Vec::new(), 0));
    seen.calm();
    let calm = goaway(ENHANCE_YOUR_CALM);
    let mut cx = cx();
    let mut bytes = &calm[..];
    while !bytes.is_empty() {
        match Pin::new(&mut watch).poll_write(&mut cx, bytes) {
            Poll::Ready(Ok(n)) => bytes = &bytes[n..],
            other => panic!("the GOAWAY is held: {other:?}"),
        }
    }
    let Poll::Ready(Err(error)) = Pin::new(&mut watch).poll_flush(&mut cx) else {
        panic!("the flush fails");
    };
    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
}

/// Writing nothing takes nothing.
#[test]
fn an_empty_write_takes_nothing() {
    let (mut watch, _) = PingWatch::new(mem(Vec::new(), usize::MAX));
    let written = Pin::new(&mut watch).poll_write(&mut cx(), &[]);
    assert!(matches!(written, Poll::Ready(Ok(0))));
    assert!(watch.io.written.is_empty());
}
