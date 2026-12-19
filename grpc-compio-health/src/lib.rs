/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

// Adapted from tonic-health 0.14.11 `src/lib.rs` for grpc-compio.

//! The [gRPC health checking service] (`grpc.health.v1.Health`) for
//! grpc-compio.
//!
//! A [`HealthReporter`] holds the statuses. It is `Send + Sync`, so any
//! thread can update them. Each core serves them with its own
//! [`HealthServer`], made from [`HealthReporter::service`]:
//!
//! ```no_run
//! use grpc_compio::transport::Server;
//! use grpc_compio_health::{HealthReporter, HealthServer, ServingStatus};
//!
//! # async fn run() -> Result<(), grpc_compio::transport::Error> {
//! let reporter = HealthReporter::new();
//! reporter.set_service_status("helloworld.Greeter", ServingStatus::Serving);
//!
//! // On each core:
//! Server::builder()
//!     .add_service(HealthServer::new(reporter.service()))
//!     .serve("127.0.0.1:50051".parse().unwrap())
//!     .await
//! # }
//! ```
//!
//! `Check` answers `NOT_FOUND` for a service it doesn't know. `Watch` sends
//! the current status at once (`SERVICE_UNKNOWN` for an unknown service)
//! and again on each change. `List` answers every service's status.
//!
//! [gRPC health checking service]: https://github.com/grpc/grpc/blob/master/doc/health-checking.md

use std::fmt::{Display, Formatter};

pub mod client;
pub mod pb;
pub mod server;

pub use pb::health_client::HealthClient;
pub use pb::health_server::{Health, HealthServer};
pub use server::{HealthReporter, HealthService, health_reporter};

/// The health of a service, as a [`HealthReporter`] sets it.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ServingStatus {
    /// The status is unknown.
    Unknown,
    /// The service is up and serving requests.
    Serving,
    /// The service is down and not serving requests.
    NotServing,
}

impl ServingStatus {
    fn from_wire(status: u8) -> Option<Self> {
        match pb::health_check_response::ServingStatus::try_from(i32::from(status)).ok()? {
            pb::health_check_response::ServingStatus::Unknown => Some(ServingStatus::Unknown),
            pb::health_check_response::ServingStatus::Serving => Some(ServingStatus::Serving),
            pb::health_check_response::ServingStatus::NotServing => Some(ServingStatus::NotServing),
            pb::health_check_response::ServingStatus::ServiceUnknown => None,
        }
    }
}

impl Display for ServingStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            ServingStatus::Unknown => f.write_str("Unknown"),
            ServingStatus::Serving => f.write_str("Serving"),
            ServingStatus::NotServing => f.write_str("NotServing"),
        }
    }
}

impl From<ServingStatus> for pb::health_check_response::ServingStatus {
    fn from(s: ServingStatus) -> Self {
        match s {
            ServingStatus::Unknown => pb::health_check_response::ServingStatus::Unknown,
            ServingStatus::Serving => pb::health_check_response::ServingStatus::Serving,
            ServingStatus::NotServing => pb::health_check_response::ServingStatus::NotServing,
        }
    }
}
