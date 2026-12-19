//! `grpc.health.v1.Health`, the standard [gRPC health checking protocol],
//! served by grpc-compio.
//!
//! Statuses are kept by a [`HealthReporter`]. The reporter is `Send + Sync`,
//! so the code that knows whether a service is healthy can update it from
//! any thread. Every core that serves health checks asks the reporter for
//! its own [`HealthService`] and wraps it in a [`HealthServer`]:
//!
//! ```no_run
//! use grpc_compio::transport::Server;
//! use grpc_compio_health::{HealthReporter, HealthServer, ServingStatus};
//!
//! # async fn serve_one_core(reporter: HealthReporter) -> Result<(), grpc_compio::transport::Error> {
//! reporter.set_service_status("echo.Echo", ServingStatus::NotServing);
//!
//! Server::builder()
//!     .add_service(HealthServer::new(reporter.service()))
//!     .serve("[::1]:50051".parse().unwrap())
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
//!   `SERVICE_UNKNOWN` and the stream stays open.
//! - `List` returns the status of every known service.
//!
//! [gRPC health checking protocol]: https://github.com/grpc/grpc/blob/master/doc/health-checking.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

use std::fmt;

#[cfg(feature = "client")]
pub mod client;
pub mod pb;
#[cfg(feature = "server")]
pub mod server;

#[cfg(feature = "client")]
pub use pb::health_client::HealthClient;
#[cfg(feature = "server")]
pub use pb::health_server::{Health, HealthServer};
#[cfg(feature = "server")]
pub use server::{HealthReporter, HealthService, health_reporter};

use pb::health_check_response::ServingStatus as Wire;

/// The health a [`HealthReporter`] can give a service.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ServingStatus {
    /// Nothing is known about the service's health yet.
    Unknown,
    /// The service is healthy and accepting calls.
    Serving,
    /// The service should not be sent calls.
    NotServing,
}

impl ServingStatus {
    fn name(self) -> &'static str {
        match self {
            Self::Unknown => "Unknown",
            Self::Serving => "Serving",
            Self::NotServing => "NotServing",
        }
    }
}

impl fmt::Display for ServingStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl From<ServingStatus> for Wire {
    fn from(status: ServingStatus) -> Wire {
        match status {
            ServingStatus::Unknown => Wire::Unknown,
            ServingStatus::Serving => Wire::Serving,
            ServingStatus::NotServing => Wire::NotServing,
        }
    }
}
