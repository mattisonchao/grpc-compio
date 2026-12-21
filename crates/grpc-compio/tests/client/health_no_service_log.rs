//! A server without the health service: the channel logs that health
//! checking is off for the connection (and treats it as healthy). The log
//! is captured by a process-wide subscriber that only records events from
//! the threads a test registers, so tests running in parallel don't mix.

use std::fmt::Write as _;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::ThreadId;
use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::server::Server;
use grpc_compio::{Request, Status, rt};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Metadata, Subscriber};

use crate::common::script::{path, script};
use crate::common::start;

/// The lines logged on each registered thread.
type Lines = Arc<Mutex<Vec<String>>>;

/// Records the events of registered threads, at every level.
struct ByThread {
    threads: Mutex<Vec<(ThreadId, Lines)>>,
}

impl ByThread {
    fn lines(&self) -> Option<Lines> {
        let me = std::thread::current().id();
        let threads = self.threads.lock().unwrap();
        threads
            .iter()
            .find(|(id, _)| *id == me)
            .map(|(_, lines)| lines.clone())
    }
}

/// Writes an event's fields as `name=value`, the message as it is.
struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        if field.name() == "message" {
            let _ = write!(self.0, "{value:?}");
        } else {
            let _ = write!(self.0, "{}={value:?}", field.name());
        }
    }
}

impl Subscriber for ByThread {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        // Whether a callsite is enabled depends on the thread.
        Interest::sometimes()
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && self.lines().is_some()
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        if let Some(lines) = self.lines() {
            let mut line = Line(String::new());
            event.record(&mut line);
            lines.lock().unwrap().push(line.0);
        }
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Installs the subscriber once for the whole test binary, and registers
/// this thread with it. Returns the lines logged on this thread.
fn capture_this_thread() -> Lines {
    static SUBSCRIBER: OnceLock<&'static ByThread> = OnceLock::new();
    let subscriber = SUBSCRIBER.get_or_init(|| {
        let subscriber: &'static ByThread = Box::leak(Box::new(ByThread {
            threads: Mutex::new(Vec::new()),
        }));
        tracing::subscriber::set_global_default(StaticRef(subscriber))
            .expect("no other global subscriber in this test binary");
        subscriber
    });
    let lines = Lines::default();
    subscriber
        .threads
        .lock()
        .unwrap()
        .push((std::thread::current().id(), lines.clone()));
    lines
}

/// A `'static` reference, as the owned subscriber `set_global_default`
/// takes.
struct StaticRef(&'static ByThread);

impl Subscriber for StaticRef {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        self.0.register_callsite(metadata)
    }
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.0.enabled(metadata)
    }
    fn new_span(&self, attributes: &Attributes<'_>) -> Id {
        self.0.new_span(attributes)
    }
    fn record(&self, span: &Id, values: &Record<'_>) {
        self.0.record(span, values)
    }
    fn record_follows_from(&self, span: &Id, follows: &Id) {
        self.0.record_follows_from(span, follows)
    }
    fn event(&self, event: &Event<'_>) {
        self.0.event(event)
    }
    fn enter(&self, span: &Id) {
        self.0.enter(span)
    }
    fn exit(&self, span: &Id) {
        self.0.exit(span)
    }
}

/// A balanced channel checks health on each connection; the server has no
/// health service, so it logs that checking is off and still serves calls.
#[test]
fn a_server_without_the_health_service_is_logged_and_used() {
    let lines = capture_this_thread();
    rt::test(move || {
        let lines = lines.clone();
        async move {
            let server = start(script(|_| async { Status::ok("") }), Server::builder()).await;
            let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
                .unwrap()
                .health_check_service("");
            let channel = Channel::balance_list([endpoint]);
            let stream = channel
                .call(&path("Checked"), Request::new(()), 1024)
                .await
                .expect("the call opens: no health service counts as healthy");
            stream.close_send();
            while stream.message().await.expect("the call ends OK").is_some() {}

            let logged = |lines: &Lines| {
                lines
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|line| line.contains("the server has no health service"))
            };
            let give_up = rt::now() + Duration::from_secs(5);
            while !logged(&lines) {
                assert!(rt::now() < give_up, "logged: {:?}", lines.lock().unwrap());
                rt::sleep(Duration::from_millis(5)).await;
            }
            let found = lines
                .lock()
                .unwrap()
                .iter()
                .find(|line| line.contains("the server has no health service"))
                .cloned()
                .unwrap();
            assert!(
                found.contains("health checking is off for this connection"),
                "{found}"
            );
            channel.close();
            server.shutdown().await;
        }
    });
}
