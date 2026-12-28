//! `grpc.health.v1.Health`, the standard [gRPC health checking protocol],
//! served by grpc-compio.
//!
//! Statuses are kept by a [`HealthReporter`]. The reporter is `Send + Sync`,
//! so the code that knows whether a service is healthy can update it from
//! any thread. Every slot that serves health checks asks the reporter for
//! its own [`HealthService`] and turns it into a [`HealthServer`] with
//! [`HealthService::into_server`]:
//!
//! ```no_run
//! use grpc_compio::server::Server;
//! use grpc_compio_health::{HealthReporter, ServingStatus};
//!
//! # async fn serve_one_slot(reporter: HealthReporter) -> Result<(), grpc_compio::transport::Error> {
//! reporter.set_service_status("echo.Echo", ServingStatus::NotServing);
//!
//! Server::builder().listen("[::1]:50051".parse().unwrap())
//!     .add_service(reporter.service().into_server())
//!     .serve()
//!     .await
//! # }
//! ```
//!
//! The three methods behave as follows:
//!
//! - `Check` returns the status of the named service, or fails with
//!   `NOT_FOUND` when the reporter has never heard of it.
//! - `Watch` streams the status straight away, then again every time it
//!   changes. A service the reporter doesn't know is reported as
//!   `SERVICE_UNKNOWN` and the stream stays open. When the server's
//!   graceful shutdown starts, the stream ends with `CANCELLED`, so open
//!   watches don't hold the shutdown up; [`HealthReporter::shutdown`]
//!   before it tells them `NOT_SERVING` first.
//! - `List` returns the status of every known service.
//!
//! [gRPC health checking protocol]: https://github.com/grpc/grpc/blob/master/doc/health-checking.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(feature = "client")]
pub mod client;
pub mod pb;
#[cfg(feature = "server")]
pub mod server;
mod status;

#[cfg(feature = "client")]
pub use pb::health_client::HealthClient;
#[cfg(feature = "server")]
pub use pb::health_server::{Health, HealthServer};
#[cfg(feature = "server")]
pub use server::{HealthReporter, HealthService, health_reporter};

pub use self::status::ServingStatus;
