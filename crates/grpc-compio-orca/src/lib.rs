//! ORCA backend metrics for grpc-compio, as gRFC [A51] and [A64] describe
//! them: a server reports its load to the clients that balance across it,
//! with each call and on a separate stream.
//!
//! # Server
//!
//! Wrap a service in [`BackendMetrics`]. Each call's handler finds a
//! [`CallMetricRecorder`] in its request and records what it knows; the
//! report goes back to the client as an `OrcaLoadReport` in the call's
//! `endpoint-load-metrics-bin` trailer.
//!
//! Metrics of the whole server go in a [`ServerMetricRecorder`], which any
//! thread can update. They fill in what a call didn't record (with
//! [`BackendMetrics::server_metrics`]), and an [`OrcaService`] on
//! each slot streams them out of band.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use grpc_compio::server::Server;
//! use grpc_compio_orca::{BackendMetrics, OrcaService, ServerMetricRecorder};
//! # use grpc_compio::server::{Call, NamedService, Service};
//! # use grpc_compio::Status;
//! # struct Greeter;
//! # impl NamedService for Greeter { const NAME: &'static str = "helloworld.Greeter"; }
//! # impl Service for Greeter { async fn call(&self, _: Call) -> Status { Status::ok("") } }
//!
//! # async fn serve_one_slot(server_metrics: ServerMetricRecorder) -> Result<(), grpc_compio::transport::Error> {
//! // Somewhere else, a sampler calls `server_metrics.set_cpu_utilization(..)`.
//! Server::builder().listen("[::1]:50051".parse().unwrap())
//!     .add_service(BackendMetrics::new(Greeter).server_metrics(&server_metrics))
//!     .add_service(
//!         OrcaService::new(&server_metrics)
//!             .min_report_interval(Duration::from_secs(10))
//!             .into_server(),
//!     )
//!     .serve()
//!     .await
//! # }
//! ```
//!
//! # Client
//!
//! [`load_report`] reads a call's report from its trailers, and the
//! [`client`] module hooks it into calls: a [`client::LoadReportHook`] on
//! one [`ClientStream`](grpc_compio::client::ClientStream), a
//! [`client::LoadReportInterceptor`] on a channel for every call. A
//! [`client::OobWatcher`] keeps an out-of-band stream to one server open
//! for any number of listeners.
//!
//! [A51]: https://github.com/grpc/proposal/blob/master/A51-custom-backend-metrics.md
//! [A64]: https://github.com/grpc/proposal/blob/master/A64-lrs-custom-metrics.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod client;
pub mod pb;
mod report;
mod server;
mod service;

pub use pb::OrcaLoadReport;
pub use report::{LOAD_REPORT_TRAILER, LoadReportError, load_report};
pub use server::{BackendMetrics, CallMetricRecorder, ServerMetricRecorder};
pub use service::{DEFAULT_MIN_REPORT_INTERVAL, OrcaService, ReportStream};
