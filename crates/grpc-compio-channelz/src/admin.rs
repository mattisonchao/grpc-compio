//! The admin services: everything an operator's tools need, added to a
//! server in one call.
//!
//! Today that is channelz; CSDS (the xDS configuration dump) joins it once
//! grpc-compio has an xDS client.

use grpc_compio::channelz::Channelz;
use grpc_compio::transport::{Router, Server};

use crate::{ChannelzServer, ChannelzService};

/// Has `server` report to `channelz` and serve the admin services from it.
/// Add the application's services to the router it returns.
///
/// ```no_run
/// use grpc_compio::transport::Server;
/// use grpc_compio_channelz::Channelz;
/// use grpc_compio_channelz::admin::add_admin_services;
///
/// # async fn serve_one_core(channelz: Channelz) -> Result<(), grpc_compio::transport::Error> {
/// add_admin_services(Server::builder(), &channelz)
///     .serve("[::1]:50051".parse().unwrap())
///     .await
/// # }
/// ```
pub fn add_admin_services(server: Server, channelz: &Channelz) -> Router {
    server
        .channelz(channelz)
        .add_service(ChannelzServer::new(ChannelzService::new(channelz.clone())))
}
