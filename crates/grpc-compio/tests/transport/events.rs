//! A `tracing` subscriber that keeps every event, for tests of code that
//! reports through `tracing` alone. It is the thread's default for the
//! closure it runs, so the test's compio runtime (one thread) sees it.

use std::fmt::{self, Write as _};
use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

/// Every event, each as its level (`level=WARN`), then its fields
/// (`name=value`, the message first).
#[derive(Default, Clone)]
pub struct Events(Arc<Mutex<Vec<String>>>);

impl Events {
    /// The events so far.
    pub fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Whether one event has all of `parts`.
    pub fn logged(&self, parts: &[&str]) -> bool {
        self.lines()
            .iter()
            .any(|event| parts.iter().all(|part| event.contains(part)))
    }

    /// Waits, up to 10 s, until one event has all of `parts`: what a
    /// connection logs as it ends may come after the client sees it end.
    pub async fn until_logged(&self, parts: &[&str]) {
        for _ in 0..1000 {
            if self.logged(parts) {
                return;
            }
            grpc_compio::rt::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
}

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
        let mut line = Line(format!("level={}", event.metadata().level()));
        event.record(&mut line);
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(line.0);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Whether `capture` sees the events of a test body under `rt::test`.
/// compio-sim runs the body on threads of its own, which the capture,
/// a thread's default, doesn't cover.
#[allow(
    dead_code,
    reason = "not every test binary that includes this module reads it"
)]
pub const RUNTIME_EVENTS: bool = !cfg!(compio_sim);

/// Runs `f` with a subscriber that takes every event at every level, so
/// the fields of `tracing` macros are evaluated and formatted.
pub fn capture<T>(f: impl FnOnce(&Events) -> T) -> (T, Events) {
    keep_a_second_dispatcher();
    let events = Events::default();
    let out = tracing::subscriber::with_default(events.clone(), || f(&events));
    (out, events)
}

/// Keeps a second, never-dropped dispatcher alive, as grpc-compio's unit
/// tests do (#182). tracing-core caches each callsite's interest, and
/// while only one dispatcher is alive it asks the registering thread's own
/// default: a test thread without a capture can then cache `never` for a
/// callsite a capture on another thread is using, and the capture misses
/// that event. With a second dispatcher alive, every rebuild asks all live
/// dispatchers.
fn keep_a_second_dispatcher() {
    static KEEP: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    KEEP.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
}
