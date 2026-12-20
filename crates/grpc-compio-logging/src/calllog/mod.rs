//! Call logs (gRPC observability logging): a structured entry for each
//! chosen event of each chosen call, with its payload truncated as the
//! [`Config`] says, handed to a [`LogSink`].
//!
//! ```
//! use std::cell::RefCell;
//! use std::rc::Rc;
//!
//! use grpc_compio::server::Server;
//! use grpc_compio_logging::calllog::{CallLog, Config, LogEntry, Rule};
//!
//! let config = Config::new()
//!     .server(Rule::all().payloads(1024, 256))
//!     .client(Rule::all());
//! // Any `Fn(LogEntry)` is a sink; here, one line of JSON per entry.
//! let log = CallLog::new(config, |entry: LogEntry| println!("{}", entry.to_json()));
//!
//! let server = Server::builder().observer(log.clone());
//! ```
//!
//! An entry carries the call's id (process-wide, shared with binary logs),
//! its sequence number among the call's logged entries (from 1), the side
//! that logged it, the service and method, and the event's payload: the
//! application's metadata (as in binary logs: not `grpc-*` but
//! `grpc-trace-bin`, nor `content-type`, `user-agent`, `te`), the timeout,
//! the status, or the message and its length.

mod call_log;
mod config;
mod entry;
mod logger;
#[cfg(test)]
mod tests;

pub use self::call_log::CallLog;
use self::call_log::{code_name, rfc3339};
pub use self::config::{Config, ConfigError, EventKind, Events, MethodPattern, Rule};
pub use self::entry::{LogEntry, Payload};
pub use self::logger::Logger;

/// Takes the entries of a [`CallLog`], one at a time, in the order the
/// events happened on each call.
///
/// `log` runs inline with the call, on its core: a sink should be quick
/// (buffer, or hand off). Any `Fn(LogEntry)` is a sink.
pub trait LogSink: 'static {
    /// Takes one entry.
    fn log(&self, entry: LogEntry);
}
