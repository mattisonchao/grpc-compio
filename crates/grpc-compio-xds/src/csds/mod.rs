//! CSDS: the client status discovery service ([gRFC A40]), which reports
//! every xDS resource a client subscribes to, its version and status, and
//! why the last version was rejected.
//!
//! ```no_run
//! use grpc_compio::server::Server;
//! use grpc_compio_xds::bootstrap::Bootstrap;
//! use grpc_compio_xds::client::XdsClient;
//! use grpc_compio_xds::csds::CsdsService;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let client = XdsClient::new(Bootstrap::from_env()?);
//! Server::builder().listen("[::1]:50052".parse()?)
//!     .add_service(CsdsService::new([client]).into_server())
//!     .serve()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! [gRFC A40]: https://github.com/grpc/proposal/blob/master/A40-csds-support.md

use std::future::Future;
use std::pin::Pin;

pub use self::fetch::{CsdsEntry, fetch_client_status};
pub use self::server::{CsdsService, StatusStream};
use crate::pb::envoy::service::status::v3::ClientStatusResponse;
pub use crate::pb::envoy::service::status::v3::client_status_discovery_service_server::{
    ClientStatusDiscoveryService, ClientStatusDiscoveryServiceServer,
};

type Pending = Pin<Box<dyn Future<Output = ClientStatusResponse>>>;

mod fetch;
mod server;
#[cfg(test)]
mod tests;
