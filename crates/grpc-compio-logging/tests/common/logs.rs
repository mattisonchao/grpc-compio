//! A global `tracing` subscriber that keeps the loggers' events, with the
//! name of the span each went to. Slot threads need it too, so it is the
//! global default and the tests take turns.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::thread::ThreadId;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Subscriber;
use tracing::{Event, Metadata};

/// One logger event.
#[derive(Debug, Clone)]
pub struct LogEvent {
    pub target: String,
    /// The event's kind (`client_header`, ...).
    pub message: String,
    pub fields: BTreeMap<String, String>,
    /// The span it went to (`grpc.server`, `grpc.client`), if any.
    pub span: Option<&'static str>,
}

impl LogEvent {
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }
}

#[derive(Default)]
struct State {
    next: u64,
    names: HashMap<u64, &'static Metadata<'static>>,
    stacks: HashMap<ThreadId, Vec<u64>>,
    events: Vec<LogEvent>,
}

#[derive(Default, Clone)]
pub struct Logs(Arc<Mutex<State>>);

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl Visit for Fields<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl Logs {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Forgets the events so far.
    pub fn clear(&self) {
        self.state().events.clear();
    }

    /// The events under `target` so far.
    pub fn events(&self, target: &str) -> Vec<LogEvent> {
        self.state()
            .events
            .iter()
            .filter(|e| e.target == target)
            .cloned()
            .collect()
    }

    /// Takes the events under `target` that `pick` picks.
    pub fn take(&self, target: &str, pick: impl Fn(&LogEvent) -> bool) -> Vec<LogEvent> {
        let mut state = self.state();
        let (taken, kept) = std::mem::take(&mut state.events)
            .into_iter()
            .partition(|e| e.target == target && pick(e));
        state.events = kept;
        taken
    }
}

impl Subscriber for Logs {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let mut state = self.state();
        state.next += 1;
        let id = state.next;
        state.names.insert(id, attrs.metadata());
        Id::from_u64(id)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let target = event.metadata().target();
        if !target.starts_with("grpc_compio::calllog")
            && !target.starts_with("grpc_compio::binarylog")
        {
            return;
        }
        let mut state = self.state();
        let span = match event.parent() {
            Some(id) => Some(id.into_u64()),
            None if event.is_root() => None,
            None => state
                .stacks
                .get(&std::thread::current().id())
                .and_then(|s| s.last().copied()),
        };
        let span = span.and_then(|id| state.names.get(&id).map(|m| m.name()));
        let mut fields = BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        let message = fields.remove("message").unwrap_or_default();
        state.events.push(LogEvent {
            target: target.to_owned(),
            message,
            fields,
            span,
        });
    }

    fn enter(&self, span: &Id) {
        let thread = std::thread::current().id();
        self.state()
            .stacks
            .entry(thread)
            .or_default()
            .push(span.into_u64());
    }

    fn current_span(&self) -> tracing_core::span::Current {
        let state = self.state();
        let current = state
            .stacks
            .get(&std::thread::current().id())
            .and_then(|s| s.last().copied());
        match current {
            Some(id) => tracing_core::span::Current::new(Id::from_u64(id), state.names[&id]),
            None => tracing_core::span::Current::none(),
        }
    }

    fn exit(&self, span: &Id) {
        let mut state = self.state();
        let thread = std::thread::current().id();
        if let Some(stack) = state.stacks.get_mut(&thread)
            && let Some(at) = stack.iter().rposition(|&s| s == span.into_u64())
        {
            stack.remove(at);
        }
    }
}

/// The global capture; the guard keeps other tests out.
pub fn logs() -> (Logs, MutexGuard<'static, ()>) {
    static LOGS: OnceLock<Logs> = OnceLock::new();
    static TURN: Mutex<()> = Mutex::new(());
    let turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let logs = LOGS
        .get_or_init(|| {
            let logs = Logs::default();
            tracing::subscriber::set_global_default(logs.clone()).unwrap();
            logs
        })
        .clone();
    (logs, turn)
}
