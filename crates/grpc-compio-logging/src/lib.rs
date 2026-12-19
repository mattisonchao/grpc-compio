//! Call logging for grpc-compio.
//!
//! - [`binarylog`]: binary logs as gRFC A16 defines them, entries of the
//!   `grpc.binarylog.v1` proto for each event of a call, chosen by the
//!   `GRPC_BINARY_LOG_FILTER` syntax and written to a [`binarylog::Sink`].

pub mod binarylog;
