//! The transport's I/O wrappers on hand-made streams, and a `tracing`
//! subscriber that keeps events, for tests whose code reports through
//! `tracing` alone.

use std::fmt::{self, Write as _};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use super::io::TrackedIo;
use super::peer_settings::{Direction, PeerSettings};

// --- Events -----------------------------------------------------------------

/// Every event, each as its fields (`name=value`, the message first).
#[derive(Default, Clone)]
struct Events(Arc<Mutex<Vec<String>>>);

/// An event's or span's fields as one line.
#[derive(Default)]
struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        let _ = write!(self.0, "{}={value:?}", field.name());
    }
}

impl Subscriber for Events {
    // Asked at each callsite every time: an "always" cached for the
    // process would turn spans on in tests without a subscriber.
    fn register_callsite(&self, _: &'static Metadata<'static>) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, span: &Attributes<'_>) -> Id {
        span.record(&mut Line::default());
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, values: &Record<'_>) {
        values.record(&mut Line::default());
    }

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut line = Line::default();
        event.record(&mut line);
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(line.0);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Runs `f` with a subscriber that takes every event at every level, so
/// the fields of `tracing` macros are evaluated and formatted. Returns what
/// `f` did and the events, one line each.
pub(crate) fn capture<T>(f: impl FnOnce() -> T) -> (T, Vec<String>) {
    crate::test_support::keep_a_second_dispatcher();
    let events = Events::default();
    let out = tracing::subscriber::with_default(events.clone(), f);
    let lines = std::mem::take(&mut *events.0.lock().unwrap_or_else(|e| e.into_inner()));
    (out, lines)
}

/// Whether `capture` sees the events of a test body under `rt::test`.
/// compio-sim runs the body on threads of its own, which the capture,
/// a thread's default, doesn't cover.
#[allow(dead_code)] // used only by the client tests of some feature sets
pub(crate) const RUNTIME_EVENTS: bool = !cfg!(compio_sim);

/// Whether one of `events` has all of `parts`.
pub(crate) fn logged(events: &[String], parts: &[&str]) -> bool {
    events
        .iter()
        .any(|event| parts.iter().all(|part| event.contains(part)))
}

#[test]
fn capture_keeps_events_with_their_fields() {
    let ((), events) = capture(|| {
        let _span = tracing::info_span!("outer", n = 1).entered();
        tracing::warn!(answer = 42, "an event");
    });
    assert!(logged(&events, &["an event", "answer=42"]), "{events:?}");
}

// --- TrackedIo --------------------------------------------------------------

/// A stream at its end that takes no bytes: reads give EOF, writes 0.
struct Stuck;

impl AsyncRead for Stuck {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Stuck {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, _: &[u8]) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(0))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// A peer settings reader that rewrites: it caps the encoder's table.
fn rewriting(direction: Direction) -> PeerSettings {
    PeerSettings::new(direction, Some(0))
}

/// A connection that ends while the peer's settings are being rewritten
/// reads as ended: no bytes, no error.
#[test]
fn a_rewriting_read_at_the_end_gives_no_bytes() {
    let (mut io, _) = TrackedIo::new(
        Stuck,
        rewriting(Direction::ToClient),
        PeerSettings::new(Direction::ToServer, None),
    );
    let mut cx = Context::from_waker(Waker::noop());
    let mut storage = [0; 64];
    let mut buf = ReadBuf::new(&mut storage);
    let read = Pin::new(&mut io).poll_read(&mut cx, &mut buf);
    assert!(matches!(read, Poll::Ready(Ok(()))), "{read:?}");
    assert!(buf.filled().is_empty());
    assert_eq!(io.bytes_read().get(), 0);
}

/// Rewritten bytes the stream takes none of fail the write with
/// `WriteZero`, as a plain write to it would.
#[test]
fn rewritten_bytes_a_stream_takes_none_of_fail_with_write_zero() {
    let (mut io, _) = TrackedIo::new(
        Stuck,
        PeerSettings::new(Direction::ToClient, None),
        rewriting(Direction::ToServer),
    );
    let mut cx = Context::from_waker(Waker::noop());
    // The client preface, then an empty SETTINGS frame.
    let mut preface = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    preface.extend_from_slice(&[0, 0, 0, 0x4, 0, 0, 0, 0, 0]);
    let wrote = Pin::new(&mut io).poll_write(&mut cx, &preface);
    let Poll::Ready(Err(error)) = wrote else {
        panic!("the write didn't fail: {wrote:?}");
    };
    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
}

// --- Debug ------------------------------------------------------------------

/// `CompioIo` says what it is without its stream's internals.
#[test]
fn compio_io_debug_names_the_type() {
    crate::rt::test(|| async {
        let listener = compio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stream = compio::net::TcpStream::connect(addr).await.unwrap();
        let io = super::CompioIo::new(stream);
        assert_eq!(format!("{io:?}"), "CompioIo { .. }");
    });
}
