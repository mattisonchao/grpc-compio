use std::fmt;
use std::rc::Rc;
use std::time::{SystemTime, UNIX_EPOCH};

use grpc_compio::client::GrpcService;
use grpc_compio::service::{CallInfo, CallObserver};
use grpc_compio::{Code, Status};

use super::config::{Config, EventKind, Events};
use super::{LogEntry, LogSink, Logger, Payload};
use crate::capture::{self, CallRecord, Event, LogSpan, LoggedChannel, Recorder, Side};

/// A call log: logs the calls and events its [`Config`] picks into its
/// [`LogSink`].
///
/// Use it as a server's observer for the calls the server serves, and
/// wrap channels with [`channel`](CallLog::channel) for the calls made on
/// them. Cheap to clone (an `Rc`) and `!Send`: build one per core.
#[derive(Clone)]
pub struct CallLog {
    pub(super) inner: Rc<Inner>,
}

pub(super) struct Inner {
    config: Config,
    sink: Rc<dyn LogSink>,
}

impl fmt::Debug for CallLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallLog")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl CallLog {
    /// A log of the calls `config` picks, handed to `sink`.
    pub fn new(config: Config, sink: impl LogSink) -> Self {
        CallLog {
            inner: Rc::new(Inner {
                config,
                sink: Rc::new(sink),
            }),
        }
    }

    /// The configuration picking the calls and events logged.
    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    /// Wraps `channel` (or any [`GrpcService`]) so the calls made on it
    /// are logged by the client rules.
    pub fn channel<S: GrpcService>(&self, channel: S) -> LoggedChannel<S> {
        LoggedChannel::new(channel, self.inner.clone())
    }
}

/// Logs the calls a server serves, by the server rules.
impl CallObserver for CallLog {
    type Span = LogSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> LogSpan {
        LogSpan::start(&*self.inner, call)
    }
}

impl Recorder for Inner {
    fn start(&self, side: Side, method: &str) -> Option<Box<dyn CallRecord>> {
        let (rule, logger) = match side {
            Side::Client => (self.config.client_rule(method)?, Logger::Client),
            Side::Server => (self.config.server_rule(method)?, Logger::Server),
        };
        let name = method.strip_prefix('/').unwrap_or(method);
        let (service, method) = name.rsplit_once('/').unwrap_or(("", name));
        Some(Box::new(Call {
            sink: self.sink.clone(),
            id: capture::next_call_id(),
            sequence: std::cell::Cell::new(0),
            logger,
            service: service.to_owned(),
            method: method.to_owned(),
            events: rule.events,
            metadata_limit: rule.max_metadata_bytes,
            message_limit: rule.max_message_bytes,
        }))
    }
}

/// One logged call.
pub(super) struct Call {
    sink: Rc<dyn LogSink>,
    id: u64,
    sequence: std::cell::Cell<u64>,
    logger: Logger,
    service: String,
    method: String,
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
        let mut payload = Payload::default();
        let mut truncated = false;
        let mut authority = None;
        let mut peer = None;
        let mut metadata = |m| {
            let (pairs, cut) = capture::metadata_pairs(m, self.metadata_limit);
            truncated |= cut;
            pairs.into_iter().map(|p| (p.key, p.value)).collect()
        };
        match event {
            Event::ClientHeader {
                metadata: m,
                authority: a,
                timeout,
                peer: p,
            } => {
                payload.metadata = metadata(m);
                payload.timeout = timeout;
                authority = a.map(str::to_owned);
                peer = p;
            }
            Event::ServerHeader { metadata: m } => payload.metadata = metadata(m),
            Event::ClientMessage(message) | Event::ServerMessage(message) => {
                let kept = message.len().min(self.message_limit);
                truncated = kept < message.len();
                payload.message_length = Some(message.len());
                payload.message = Some(message[..kept].to_vec());
            }
            Event::ServerTrailer {
                metadata: m,
                status,
            } => {
                payload.metadata = metadata(m);
                set_status(&mut payload, status);
            }
            Event::ClientHalfClose | Event::Cancel => {}
        }
        let sequence = self.sequence.get() + 1;
        self.sequence.set(sequence);
        self.sink.log(LogEntry {
            call_id: self.id,
            sequence_id: sequence,
            kind,
            logger: self.logger,
            timestamp: SystemTime::now(),
            service_name: self.service.clone(),
            method_name: self.method.clone(),
            authority,
            peer,
            payload,
            payload_truncated: truncated,
        });
    }
}

fn kind_of(event: &Event<'_>) -> EventKind {
    match event {
        Event::ClientHeader { .. } => EventKind::ClientHeader,
        Event::ServerHeader { .. } => EventKind::ServerHeader,
        Event::ClientMessage(_) => EventKind::ClientMessage,
        Event::ServerMessage(_) => EventKind::ServerMessage,
        Event::ClientHalfClose => EventKind::ClientHalfClose,
        Event::ServerTrailer { .. } => EventKind::ServerTrailer,
        Event::Cancel => EventKind::Cancel,
    }
}

fn set_status(payload: &mut Payload, status: &Status) {
    payload.status_code = Some(status.code());
    payload.status_message = Some(status.message().to_owned());
    if !status.details().is_empty() {
        payload.status_details = Some(status.details().to_vec());
    }
}

/// The name of `code` as gRPC spells it: `OK`, `DEADLINE_EXCEEDED`, ...
pub(super) fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

/// `t` as RFC 3339 in UTC, with nanoseconds: `2026-12-18T09:30:00.000000001Z`.
pub(super) fn rfc3339(t: SystemTime) -> String {
    let since = t.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = since.as_secs();
    let (days, rest) = (secs / 86_400, secs % 86_400);
    let (year, month, day) = civil_date(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:09}Z",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60,
        since.subsec_nanos()
    )
}

/// The proleptic Gregorian date `days` days after 1970-01-01.
fn civil_date(days: u64) -> (u64, u64, u64) {
    // Count from 0000-03-01 in 400-year eras of 146 097 days, so leap
    // days fall at the end of each year.
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    (year, month, day)
}
