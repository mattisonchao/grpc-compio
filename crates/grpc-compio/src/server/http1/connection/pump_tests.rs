//! One exchange's pump, polled by hand: what it does when the call resets
//! its stream, and when the call's window of request body is full.

use std::task::Waker;

use super::*;
use crate::server::shutdown::Shutdown;

const LIMIT: usize = 16 * 1024;

/// A socket that never has anything to read, counting the reads tried, and
/// takes every write.
#[derive(Default)]
struct Quiet {
    reads: usize,
}

impl AsyncRead for Quiet {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.reads += 1;
        Poll::Pending
    }
}

impl AsyncWrite for Quiet {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// A request with a body of `length` bytes, `arrived` of them already read
/// after its head: the head and what is left in the buffer.
fn request(length: usize, arrived: usize) -> (RequestHead, BytesMut) {
    let mut buf = BytesMut::from(
        format!("POST /pkg.Svc/Call HTTP/1.1\r\nhost: h\r\ncontent-length: {length}\r\n\r\n")
            .as_bytes(),
    );
    buf.extend_from_slice(&vec![1; arrived]);
    let head = codec::parse_head(&mut buf, LIMIT).unwrap().unwrap();
    (head, buf)
}

/// A call that resets its stream ends the connection before anything else.
#[test]
fn a_reset_call_breaks_the_connection() {
    let (mut head, mut buf) = request(4, 0);
    let (exchange, mut stream) = pair(head.parts.version, false);
    stream.reset(0);
    let shutdown = Shutdown::default();
    let goaway = shutdown.watch();
    let mut io = Quiet::default();
    let mut pump = Pump {
        io: &mut io,
        buf: &mut buf,
        exchange: &exchange,
        body: &mut head.body,
        window: 1024,
        limit: LIMIT,
        pending: VecDeque::new(),
        goaway: &goaway,
        closing: false,
        responded: false,
        discarded: 0,
    };
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(pump.poll(&mut cx), Poll::Ready(None)));
    assert_eq!(io.reads, 0);
}

/// Once the call holds a window of body it hasn't read, the pump stops
/// reading until the call makes room.
#[test]
fn a_full_window_stops_reading_the_body() {
    let (mut head, mut buf) = request(200, 100);
    let (exchange, mut stream) = pair(head.parts.version, false);
    let shutdown = Shutdown::default();
    let goaway = shutdown.watch();
    let mut io = Quiet::default();
    let mut pump = Pump {
        io: &mut io,
        buf: &mut buf,
        exchange: &exchange,
        body: &mut head.body,
        window: 4,
        limit: LIMIT,
        pending: VecDeque::new(),
        goaway: &goaway,
        closing: false,
        responded: false,
        discarded: 0,
    };
    let mut cx = Context::from_waker(Waker::noop());
    assert!(pump.poll(&mut cx).is_pending());
    assert!(pump.poll(&mut cx).is_pending());
    assert!(buf.is_empty(), "what had arrived went to the call");
    assert_eq!(io.reads, 0, "nothing more is read while the window is full");
    let mut held = 0;
    while let Poll::Ready(Some(Ok(data))) = stream.poll_data(&mut cx) {
        held += data.len();
    }
    assert_eq!(held, 100);
}
