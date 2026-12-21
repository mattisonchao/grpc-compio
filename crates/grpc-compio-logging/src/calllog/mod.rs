//! Call logs (gRPC observability logging): a `tracing` event for each
//! chosen event of each chosen call, with its payload truncated as the
//! [`Config`] says.
//!
//! ```
//! use grpc_compio::server::Server;
//! use grpc_compio_logging::calllog::{CallLog, Config, Rule};
//!
//! let config = Config::new()
//!     .server(Rule::all().payloads(1024, 256))
//!     .client(Rule::all());
//! let log = CallLog::new(config);
//!
//! let server = Server::builder().observer(log.clone());
//! ```
//!
//! Each entry is an `INFO` event under the `grpc_compio::calllog` target,
//! inside the call's `grpc.server` or `grpc.client` span. Its message is
//! the event's kind: `client_header`, `server_header`, `client_message`,
//! `server_message`, `client_half_close`, `server_trailer` or `cancel`.
//! Its fields, when they apply to the kind:
//!
//! | Field | Value |
//! |---|---|
//! | `call_id` | the call's id, unique in the process and shared with binary logs |
//! | `sequence_id` | the entry's place among the call's logged entries, from 1 |
//! | `logger` | `CLIENT` or `SERVER` |
//! | `service_name`, `method_name` | `pkg.Service` and `Method` |
//! | `authority`, `peer` | the call's authority (the server's client header); the peer's address: the client's on a server's client header, the server's on a client's server header (or its trailer, for a Trailers-Only response) |
//! | `timeout_us` | what was left of the deadline when the call started (client header) |
//! | `metadata` | the application's metadata as a JSON object (headers and trailers): not `grpc-*` but `grpc-trace-bin`, nor `content-type`, `user-agent`, `te`; `-bin` values in base64 |
//! | `status_code`, `status_message`, `status_details` | the status (trailer): the code's name such as `DEADLINE_EXCEEDED`, the message, and `grpc-status-details-bin` in base64 |
//! | `message_length`, `message_data` | a message's length, and its bytes in base64 up to the limit |
//! | `payload_truncated` | `true` when metadata or message bytes were left out |
//!
//! Any `tracing` subscriber takes them: `tracing-subscriber`'s JSON
//! formatter gives one JSON object per entry, `tracing-appender` writes
//! them to rolling files, and `opentelemetry-appender-tracing` sends them
//! as OpenTelemetry log records. See the observability skill for each
//! recipe. With no subscriber interested in the target, a call isn't
//! logged at all.

mod call_log;
mod config;
#[cfg(test)]
mod tests;

pub use self::call_log::CallLog;
pub use self::config::{Config, ConfigError, EventKind, Events, MethodPattern, Rule};
