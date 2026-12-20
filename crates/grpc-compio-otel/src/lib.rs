//! OpenTelemetry metrics for [grpc-compio](grpc_compio) servers and clients,
//! with the names and attributes of [gRFC A66], as grpc-go's
//! `stats/opentelemetry` and gRPC C++ record them.
//!
//! - [`OtelObserver`] is a
//!   [`CallObserver`](grpc_compio::service::CallObserver) for both sides:
//!   [`OtelObserver::new`] on a server, set with
//!   [`Server::observer`](grpc_compio::server::Server::observer), and
//!   [`OtelObserver::client`] on a channel, set with
//!   [`Channel::observer`](grpc_compio::client::Channel::observer). A client
//!   observer also records [gRFC A96]'s per-call retry metrics (off by
//!   default; see [`OtelObserver::enable_metrics`]).
//! - Outside calls, [`OtelMetrics`] records what load-balancing policies
//!   and the xDS client report ([gRFC A78]), when they are given it.
//!
//! Each is built from an [`opentelemetry::metrics::Meter`]: the observers
//! once per core, [`OtelMetrics`] once for every core.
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
mod observer;
mod server;

pub use self::metrics::{OtelMetrics, OtelMetricsBuilder};
pub use self::observer::{OtelObserver, OtelSpan};
