//! The admin services: everything an operator's tools need, added to a
//! server in one call.
//!
//! Channelz is always there. Other admin services join through
//! [`AdminServices::add_service`] without this crate depending on them: CSDS (the
//! xDS configuration dump) from `grpc-compio-xds`, for one.

use std::fmt;

use grpc_compio::channelz::Channelz;
use grpc_compio::server::{NamedService, Service};
use grpc_compio::server::{Router, Server};

use crate::{ChannelzServer, ChannelzService};

type AddService = Box<dyn FnOnce(Router) -> Router>;

/// The admin services to add to a server: channelz, and any others given
/// with [`add_service`](Self::add_service). Build one per slot, as the services it holds
/// belong to the slot that serves them.
///
/// ```no_run
/// use grpc_compio::server::Server;
/// use grpc_compio_channelz::Channelz;
/// use grpc_compio_channelz::admin::AdminServices;
/// # use grpc_compio::server::{Call, NamedService, Service};
/// # struct Csds;
/// # impl NamedService for Csds { const NAME: &'static str = "envoy.service.status.v3.ClientStatusDiscoveryService"; }
/// # impl Service for Csds { async fn call(&self, _: Call) -> grpc_compio::Status { grpc_compio::Status::ok("") } }
///
/// # async fn serve_one_slot(channelz: Channelz) -> Result<(), grpc_compio::transport::Error> {
/// AdminServices::new(&channelz)
///     .add_service(Csds)
///     .add_to(Server::builder().listen("[::1]:50051".parse().unwrap()))
///     .serve()
///     .await
/// # }
/// ```
pub struct AdminServices {
    channelz: Channelz,
    extra: Vec<(&'static str, AddService)>,
}

impl fmt::Debug for AdminServices {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdminServices")
            .field("channelz", &self.channelz)
            .field(
                "extra",
                &self.extra.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl AdminServices {
    /// Channelz, served from `channelz`.
    pub fn new(channelz: &Channelz) -> Self {
        AdminServices {
            channelz: channelz.clone(),
            extra: Vec::new(),
        }
    }

    /// Adds `service` to the admin services.
    pub fn add_service<S: NamedService + Service>(mut self, service: S) -> Self {
        let add: AddService = Box::new(move |router: Router| router.add_service(service));
        self.extra.push((S::NAME, add));
        self
    }

    /// The names of the admin services, channelz first.
    pub fn names(&self) -> Vec<&'static str> {
        let channelz = <ChannelzServer<ChannelzService> as NamedService>::NAME;
        std::iter::once(channelz)
            .chain(self.extra.iter().map(|(name, _)| *name))
            .collect()
    }

    /// Has `server` report to channelz and serve every admin service. Add
    /// the application's services to the router it returns.
    pub fn add_to(self, server: Server) -> Router {
        let service = ChannelzService::new(self.channelz.clone()).into_server();
        let router = server.channelz(&self.channelz).add_service(service);
        self.extra
            .into_iter()
            .fold(router, |router, (_, add)| add(router))
    }
}

/// Has `server` report to `channelz` and serve the admin services from it:
/// [`AdminServices::new`] then [`add_to`](AdminServices::add_to). Add the
/// application's services to the router it returns.
///
/// ```no_run
/// use grpc_compio::server::Server;
/// use grpc_compio_channelz::Channelz;
/// use grpc_compio_channelz::admin::add_admin_services;
///
/// # async fn serve_one_slot(channelz: Channelz) -> Result<(), grpc_compio::transport::Error> {
/// add_admin_services(Server::builder().listen("[::1]:50051".parse().unwrap()), &channelz)
///     .serve()
///     .await
/// # }
/// ```
pub fn add_admin_services(server: Server, channelz: &Channelz) -> Router {
    AdminServices::new(channelz).add_to(server)
}
