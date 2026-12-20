//! OpenTelemetry metrics for [grpc-compio](grpc_compio) servers and clients,
//! with the names and attributes of [gRFC A66], as grpc-go's
//! `stats/opentelemetry` and gRPC C++ record them.
//!
//! - On a server, [`OtelObserver`] is a
//!   [`CallObserver`](grpc_compio::service::CallObserver): set it with
//!   [`Server::observer`](grpc_compio::server::Server::observer).
//! - On a client, [`OtelChannel`] wraps a channel as a
//!   [`GrpcService`](grpc_compio::client::GrpcService): make calls on it as
//!   on the channel. It also records [gRFC A96]'s per-call retry metrics
//!   (off by default; see [`OtelChannel::enable_metrics`]).
//! - Outside calls, [`OtelMetrics`] records what load-balancing policies
//!   and the xDS client report ([gRFC A78]), when they are given it.
//!
//! Each is built from an [`opentelemetry::metrics::Meter`]: the observer and
//! the channel wrapper once per core, [`OtelMetrics`] once for every core.
//! The call path takes no locks of its own: it records into the meter's
//! instruments, which are the SDK's.
//!
//! [gRFC A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
//! [gRFC A96]: https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md
//! [gRFC A78]: https://github.com/grpc/proposal/blob/master/A78-grpc-metrics-wrr-pf-xds.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod attributes;
mod client;
mod metrics;
mod server;

pub use self::client::OtelChannel;
pub use self::metrics::{OtelMetrics, OtelMetricsBuilder};
pub use self::server::{OtelObserver, OtelSpan};
