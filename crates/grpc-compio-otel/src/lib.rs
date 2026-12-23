//! OpenTelemetry metrics and trace propagation for [grpc-compio](grpc_compio)
//! servers and clients. Metrics follow the names and attributes of
//! [gRFC A66], as grpc-go's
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
//! - [`OtelPropagator`] carries OpenTelemetry trace context across calls
//!   ([gRFC A72]): W3C `traceparent` and `grpc-trace-bin` in call metadata.
//!   grpc-compio reports calls as `tracing` spans named as A72 names them
//!   (see the grpc-compio crate docs, "Tracing"); `tracing-opentelemetry`
//!   turns them into OpenTelemetry spans, and this propagator links them
//!   across processes.
//! - Outside calls, [`OtelMetrics`] records what load-balancing policies
//!   and the xDS client report ([gRFC A78]), when they are given it.
//!
//! The metrics are built from an [`opentelemetry::metrics::Meter`]: the observers
//! once per slot, [`OtelMetrics`] once for every slot.
//! The call path takes no locks of its own: it records into the meter's
//! instruments, which are the SDK's.
//!
//! The crate only records: the app picks the OpenTelemetry SDK and how the
//! metrics are exported. For Prometheus, use the official
//! [`opentelemetry-prometheus`](https://docs.rs/opentelemetry-prometheus)
//! exporter behind a small `/metrics` HTTP service of the app's own.
//!
//! [gRFC A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
//! [gRFC A96]: https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md
//! [gRFC A78]: https://github.com/grpc/proposal/blob/master/A78-grpc-metrics-wrr-pf-xds.md
//! [gRFC A72]: https://github.com/grpc/proposal/blob/master/A72-open-telemetry-tracing.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod attributes;
mod client;
#[cfg(feature = "prometheus-histograms")]
mod collector;
mod metrics;
mod observer;
mod per_slot;
mod propagator;
mod series;
mod server;

#[cfg(feature = "prometheus-histograms")]
#[cfg_attr(docsrs, doc(cfg(feature = "prometheus-histograms")))]
pub use self::collector::HistogramCollector;
pub use self::metrics::{OtelMetrics, OtelMetricsBuilder};
pub use self::observer::{OtelObserver, OtelSpan};
pub use self::propagator::OtelPropagator;
