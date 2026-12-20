//! Call logging for grpc-compio.
//!
//! - [`binarylog`]: binary logs as gRFC A16 defines them, entries of the
//!   `grpc.binarylog.v1` proto for each event of a call, chosen by the
//!   `GRPC_BINARY_LOG_FILTER` syntax and written to a [`binarylog::Sink`].
//! - [`calllog`]: structured call logs as gRPC observability logging has
//!   them: rules pick the methods, the events and how much of each payload
//!   to keep, and each entry goes to a [`calllog::Sink`] (with a JSON
//!   form).
//!
//! Both see calls on both sides: as a server's observer
//! ([`Server::observer`](grpc_compio::server::Server::observer)), and
//! as a channel's observer
//! ([`Channel::observer`](grpc_compio::client::Channel::observer)). A call is
//! logged as a sequence of events: the client header, client messages,
//! the half-close, the server header, server messages, and the trailer
//! with the status, or a cancel. When nothing is logged, a server or
//! channel without a logger pays nothing, and a call the logger does not
//! pick costs one lookup at its start.

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod binarylog;
pub mod calllog;
mod capture;

pub use capture::LogSpan;
