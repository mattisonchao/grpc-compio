//! OpenTelemetry metrics and trace propagation for [grpc-compio](grpc_compio)
//! servers and clients. Metrics follow the names and attributes of
//! [gRFC A66], as grpc-go's
//! `stats/opentelemetry` and gRPC C++ record them.
//!
//! # Histograms need an SDK with `MetricProducer`
//!
//! The call metrics are recorded through [nanometer]: each slot counts in
//! its own memory, with no lock and no allocation per call, and nanometer
//! adds the slots up when the metrics are collected. Its counters export
//! through any OpenTelemetry SDK. **Its histograms (call and attempt
//! durations, message sizes, A96's retry counts) are exported only when
//! the app registers `nanometer::Producer` with its reader, which needs an
//! SDK with `MetricProducer`:** none is released yet
//! ([opentelemetry-rust#3802]), so the app patches the SDK. With the
//! official SDK alone, an app gets the counters only, and so loses the
//! call times, the sizes, **and the status of calls**: A66 puts
//! `grpc.status` on the histograms only (`grpc.server.call.started` and
//! `grpc.client.attempt.started` have no status).
//!
//! ```toml
//! [dependencies]
//! nanometer = { version = "0.2", features = ["sdk"] }
//! opentelemetry_sdk = { version = "=0.33.1", features = ["experimental_metrics_producer"] }
//!
//! # Patch both crates: patching only the SDK pulls in a second copy of the API.
//! [patch.crates-io]
//! opentelemetry = { git = "https://github.com/merlimat/opentelemetry-rust", branch = "metric-producer-0.33.1" }
//! opentelemetry_sdk = { git = "https://github.com/merlimat/opentelemetry-rust", branch = "metric-producer-0.33.1" }
//! ```
//!
//! ```ignore
//! let reader = PeriodicReader::builder(exporter) // OTLP, for example
//!     .with_producer(nanometer::Producer::new())
//!     .build();
//! let provider = SdkMeterProvider::builder().with_reader(reader).build();
//! ```
//!
//! `opentelemetry-prometheus` reads no producer: an app that serves
//! Prometheus registers [`HistogramCollector`] (the `prometheus`
//! feature, which also needs the patched SDK) in the exporter's registry.
//!
//! The crate needs Rust 1.99 and `opentelemetry` 0.33.1 exactly, as
//! nanometer does.
//!
//! # What it records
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
//!   and the xDS client report ([gRFC A78]), when they are given it. These
//!   cold metrics, and the per-slot gauges, use a plain meter of the same
//!   provider, so they work with any SDK.
//!
//! Everything is recorded in the instrumentation scope `grpc-compio`,
//! without a version (nanometer's scopes have none), from the app's
//! [`MeterProvider`](opentelemetry::metrics::MeterProvider): the observers
//! once per slot, [`OtelMetrics`] once for every slot.
//!
//! - **One provider per process.** nanometer's metrics are process-wide: a
//!   metric exports through the provider of the first observer that made
//!   it. Give every observer the same provider.
//! - **Keep the provider alive for as long as you export.** Once the app's
//!   last `SdkMeterProvider` handle drops, the SDK shuts it down: its
//!   series (the counters, `OtelSlots`'s gauges, `OtelMetrics`) leave the
//!   exporter, while `HistogramCollector`'s histograms stay. Keep one in
//!   `main`, or clone it (cheaply) into the closures that build observers.
//! - **Durations** use nanometer's latency buckets: five per decade from
//!   100 ns to 63 s (Renard's R5: 100, 160, 250, 400, 630 ns, 1 µs, ...),
//!   fixed, and not A66's. Sizes and retry counts keep A66's and A96's
//!   buckets. The durations are the ones grpc-compio measures with its own
//!   clock; nanometer's timer is not used.
//! - **Bounded series.** nanometer has no cardinality cap and keeps a
//!   series for good, so each observer keeps at most 1024 values of each
//!   label and 1024 series of each metric, and the process makes at most
//!   2000 series of each metric across all its observers, its overflow
//!   series included, the SDK's default cardinality limit (also observers
//!   built one after another, a channel per backend). `grpc.method` past 1024 names is `other` (A66);
//!   `grpc.status` has 17 values and `grpc.target` one per observer;
//!   `grpc.lb.locality` and `grpc.lb.backend_service` come from the load
//!   balancer's picks (as many as the xDS config names), and
//!   `grpc.client.call.custom` from the app. A call past a bound is
//!   recorded in one overflow series per metric, whose only attribute is
//!   `otel.metric.overflow=true`, as the SDK does past its cardinality
//!   limit.
//!
//! For Prometheus, use the official
//! [`opentelemetry-prometheus`](https://docs.rs/opentelemetry-prometheus)
//! exporter behind a small `/metrics` service of the app's own, on
//! grpc-compio's `HttpServer` (its `http1` feature), and
//! [`HistogramCollector`] for the histograms. The http-server skill has the
//! whole example.
//!
//! [nanometer]: https://docs.rs/nanometer
//! [opentelemetry-rust#3802]: https://github.com/open-telemetry/opentelemetry-rust/pull/3802
//! [`HistogramCollector`]: https://docs.rs/grpc-compio-otel/latest/grpc_compio_otel/struct.HistogramCollector.html
//! [gRFC A66]: https://github.com/grpc/proposal/blob/master/A66-otel-stats.md
//! [gRFC A96]: https://github.com/grpc/proposal/blob/master/A96-retry-otel-stats.md
//! [gRFC A78]: https://github.com/grpc/proposal/blob/master/A78-grpc-metrics-wrr-pf-xds.md
//! [gRFC A72]: https://github.com/grpc/proposal/blob/master/A72-open-telemetry-tracing.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod attributes;
mod client;
#[cfg(feature = "prometheus")]
mod collector;
#[cfg(all(docsrs, not(feature = "prometheus")))]
mod collector_stub;
mod metrics;
mod observer;
mod propagator;
mod series;
mod server;
mod slots;

#[cfg(feature = "prometheus")]
#[cfg_attr(docsrs, doc(cfg(feature = "prometheus")))]
pub use self::collector::HistogramCollector;
#[cfg(all(docsrs, not(feature = "prometheus")))]
#[doc(cfg(feature = "prometheus"))]
pub use self::collector_stub::HistogramCollector;
pub use self::metrics::{OtelMetrics, OtelMetricsBuilder};
pub use self::observer::{OtelObserver, OtelSpan};
pub use self::propagator::OtelPropagator;
pub use self::slots::OtelSlots;
