//! The admin services with CSDS: channelz and the xDS configuration dump,
//! added to a server in one call (C++ `grpc::AddAdminServices`).
//!
//! C++ finds the process's xDS clients on its own. Here each slot has its
//! own clients, so the helpers take the slot's [`CsdsService`].
//!
//! ```no_run
//! use grpc_compio::server::Server;
//! use grpc_compio_channelz::Channelz;
//! use grpc_compio_xds::admin::add_admin_services;
//! use grpc_compio_xds::bootstrap::Bootstrap;
//! use grpc_compio_xds::client::XdsClient;
//! use grpc_compio_xds::csds::CsdsService;
//!
//! # async fn serve_one_slot(channelz: Channelz) -> Result<(), Box<dyn std::error::Error>> {
//! let client = XdsClient::new(Bootstrap::from_env()?);
//! add_admin_services(Server::builder().listen("[::1]:50051".parse()?), &channelz, CsdsService::new([client]))
//!     .serve()
//!     .await?;
//! # Ok(())
//! # }
//! ```

use grpc_compio::channelz::Channelz;
use grpc_compio::server::{Router, Server};
use grpc_compio_channelz::admin::AdminServices;

use crate::csds::CsdsService;

/// Channelz served from `channelz`, and CSDS served by `csds`. Add more
/// admin services with [`AdminServices::add_service`]. Build one per slot.
pub fn admin_services(channelz: &Channelz, csds: CsdsService) -> AdminServices {
    AdminServices::new(channelz).add_service(csds.into_server())
}

/// Has `server` report to `channelz` and serve channelz and CSDS:
/// [`admin_services`] then [`AdminServices::add_to`]. Add the application's
/// services to the router it returns.
pub fn add_admin_services(server: Server, channelz: &Channelz, csds: CsdsService) -> Router {
    admin_services(channelz, csds).add_to(server)
}
