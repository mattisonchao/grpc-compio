//! OpenTelemetry metrics for [grpc-compio](grpc_compio) servers and clients,
//! with the names and attributes of [gRFC A66], as grpc-go's
//! `stats/opentelemetry` and gRPC C++ record them.
//!
//! - On a server, [`OtelObserver`] is a
//!   [`CallObserver`](grpc_compio::service::CallObserver): set it with
//!   [`Server::observer`](grpc_compio::transport::Server::observer).
//! - On a client, [`OtelChannel`] wraps a channel as a
//!   [`GrpcService`](grpc_compio::client::GrpcService): make calls on it as
//!   on the channel. It also records [gRFC A96]'s per-call retry metrics
//!   (off by default; see [`OtelChannel::enable_metrics`]).
//!
//! Each is built from an [`opentelemetry::metrics::Meter`], once per core.
//! The call path takes no locks of its own: it records into the meter's
//! instruments, which are the SDK's.
//!
//! [gRFC A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
//! [gRFC A96]: https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod attributes;
mod client;
mod server;

pub use self::client::OtelChannel;
pub use self::server::{OtelObserver, OtelSpan};
