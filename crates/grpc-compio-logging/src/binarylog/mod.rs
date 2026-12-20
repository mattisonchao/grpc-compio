//! Binary logs (gRFC A16): an entry of the `grpc.binarylog.v1` proto for
//! each event of the calls a filter picks, as a `tracing` event.
//!
//! A [`BinaryLog`] holds a [`Filter`] (the `GRPC_BINARY_LOG_FILTER`
//! syntax). Use it as an observer: on a server to log the calls it serves,
//! and on a channel to log the calls made on it:
//!
//! ```
//! use grpc_compio::client::{Endpoint, Grpc};
//! use grpc_compio::server::Server;
//! use grpc_compio_logging::binarylog::{BinaryLog, Filter};
//!
//! let filter = Filter::from_env().unwrap().unwrap_or_default();
//! let log = BinaryLog::new(filter);
//!
//! let server = Server::builder().observer(log.clone());
//! let channel = Endpoint::from_static("http://[::1]:50051")
//!     .connect_lazy()
//!     .observer(log.clone());
//! let client = Grpc::new(channel);
//! ```
//!
//! Each entry is an `INFO` event under the `grpc_compio::binarylog`
//! target, inside the call's span, with the fields of a
//! [call log](crate::calllog) event plus `grpc_log_entry`: the encoded
//! [`GrpcLogEntry`](pb::GrpcLogEntry), in base64. To write a binary log
//! file as other gRPC implementations do, decode that field in a
//! `tracing` layer and append each entry, as the observability skill
//! shows.
//!
//! Each call gets these entries, numbered from 1 by
//! `sequence_id_within_call`, under one `call_id`: the client header (the
//! method, the application's metadata and the timeout; on the server also
//! the authority and the peer), each client message, the half-close, the
//! server header, each server message, and the trailer (the status and the
//! trailers' metadata), or a cancel instead of the trailer when the call
//! is cancelled. Messages are the serialized bytes, uncompressed. Metadata
//! leaves out what gRPC and the transport handle (`grpc-*` but
//! `grpc-trace-bin`, `content-type`, `user-agent`, `te`), and binary
//! (`-bin`) values are logged decoded.

mod binary_log;
mod filter;
pub mod pb;
#[cfg(test)]
mod tests;

pub use self::binary_log::BinaryLog;
pub use self::filter::{FILTER_ENV, Filter, FilterError, Limits};
