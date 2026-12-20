//! Binary logs (gRFC A16): an entry of the `grpc.binarylog.v1` proto for
//! each event of the calls a filter picks.
//!
//! A [`BinaryLog`] holds a [`Filter`] (the `GRPC_BINARY_LOG_FILTER`
//! syntax) and a [`Sink`]. Use it as a server's observer to log the calls
//! the server serves, and wrap channels with [`BinaryLog::channel`] to log
//! the calls made on them:
//!
//! ```no_run
//! use grpc_compio::client::{Endpoint, Grpc};
//! use grpc_compio::server::Server;
//! use grpc_compio_logging::binarylog::{BinaryLog, FileSink, Filter};
//!
//! let sink = FileSink::create("/tmp/grpc.binlog").unwrap();
//! let filter = Filter::from_env().unwrap().unwrap_or_default();
//! let log = BinaryLog::new(filter, sink);
//!
//! let server = Server::builder().observer(log.clone());
//! let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
//! let client = Grpc::new(log.channel(channel));
//! ```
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
mod sink;
#[cfg(test)]
mod tests;

pub use self::binary_log::BinaryLog;
pub use self::filter::{FILTER_ENV, Filter, FilterError, Limits};
pub use self::sink::{FileSink, ReadError, Sink, read_entries};
