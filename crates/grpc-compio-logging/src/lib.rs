//! Call logging for grpc-compio, as `tracing` events.
//!
//! - [`binarylog`]: binary logs as gRFC A16 defines them, entries of the
//!   `grpc.binarylog.v1` proto for each event of a call, chosen by the
//!   `GRPC_BINARY_LOG_FILTER` syntax; events under the
//!   `grpc_compio::binarylog` target.
//! - [`calllog`]: structured call logs as gRPC observability logging has
//!   them: rules pick the methods, the events and how much of each payload
//!   to keep; events under the `grpc_compio::calllog` target.
//!
//! Where the entries go is the `tracing` subscriber's choice: the console,
//! JSON lines, rolling files (`tracing-appender`) or OpenTelemetry logs
//! (`opentelemetry-appender-tracing`). Each entry is emitted inside its
//! call's span, so it joins the call's trace.
//!
//! Both see calls on both sides: as a server's observer
//! ([`Server::observer`](grpc_compio::server::Server::observer)), and
//! as a channel's observer
//! ([`Channel::observer`](grpc_compio::client::Channel::observer)). A call is
//! logged as a sequence of events: the client header, client messages,
//! the half-close, the server header, server messages, and the trailer
//! with the status, or a cancel. When nothing is logged, a server or
//! channel without a logger pays nothing, and a call the logger does not
//! pick costs one lookup at its start. With no subscriber interested in a
//! logger's target, no call is logged.

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod binarylog;
pub mod calllog;
mod capture;
mod emit;
#[cfg(test)]
mod test_logs;

pub use capture::LogSpan;
