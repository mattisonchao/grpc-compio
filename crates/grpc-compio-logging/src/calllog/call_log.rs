use std::cell::Cell;
use std::fmt;
use std::rc::Rc;

use grpc_compio::service::{CallInfo, CallObserver};

use super::config::{Config, Events};
use crate::capture::{self, CallRecord, Event, LogSpan, Recorder, Side};
use crate::emit::{CALLLOG_TARGET, Entry, Payload, kind_of};

/// A call log: logs the calls and events its [`Config`] picks as
/// `tracing` events under the `grpc_compio::calllog` target (see the
/// [module docs](super)).
///
/// Use it as an observer: on a server for the calls it serves, and on a
/// channel ([`Channel::observer`](grpc_compio::client::Channel::observer))
/// for the calls made on it. Cheap to clone (an `Rc`) and `!Send`: build
/// one per core.
#[derive(Clone)]
pub struct CallLog {
    pub(super) inner: Rc<Inner>,
}

pub(super) struct Inner {
    config: Config,
}

impl fmt::Debug for CallLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallLog")
            .field("config", &self.inner.config)
            .finish()
    }
}

impl CallLog {
    /// A log of the calls `config` picks.
    pub fn new(config: Config) -> Self {
        CallLog {
            inner: Rc::new(Inner { config }),
        }
    }

    /// The configuration picking the calls and events logged.
    pub fn config(&self) -> &Config {
        &self.inner.config
    }
}

/// Logs the calls a server serves by the server rules, and the calls a
/// channel makes by the client rules: set it with `Server::observer` or
/// `Channel::observer`.
impl CallObserver for CallLog {
    type Span = LogSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> LogSpan {
        LogSpan::start(&*self.inner, call)
    }
}

impl Recorder for Inner {
    fn start(&self, side: Side, method: &str) -> Option<Box<dyn CallRecord>> {
        if !tracing::enabled!(target: CALLLOG_TARGET, tracing::Level::INFO) {
            return None;
        }
        let rule = match side {
            Side::Client => self.config.client_rule(method)?,
            Side::Server => self.config.server_rule(method)?,
        };
        let name = method.strip_prefix('/').unwrap_or(method);
        let (service, method) = name.rsplit_once('/').unwrap_or(("", name));
        Some(Box::new(Call {
            id: capture::next_call_id(),
            sequence: Cell::new(0),
            side,
            service: service.into(),
            method: method.into(),
            events: rule.events,
            metadata_limit: rule.max_metadata_bytes,
            message_limit: rule.max_message_bytes,
        }))
    }
}

/// One logged call.
pub(super) struct Call {
    id: u64,
    sequence: Cell<u64>,
    side: Side,
    service: Box<str>,
    method: Box<str>,
    events: Events,
    metadata_limit: usize,
    message_limit: usize,
}

impl CallRecord for Call {
    fn record(&self, event: Event<'_>) {
        let kind = kind_of(&event);
        if !self.events.contains(kind) {
            return;
        }
        let sequence = self.sequence.get() + 1;
        self.sequence.set(sequence);
        let entry = Entry {
            call_id: self.id,
            sequence_id: sequence,
            kind,
            side: self.side,
            service_name: &self.service,
            method_name: &self.method,
            payload: Payload::of(&event, self.metadata_limit, self.message_limit),
        };
        entry.emit(None);
    }
}
