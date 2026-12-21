//! ALTS for servers: the server side of the handshake.

use std::io;

use grpc_compio::client::Endpoint;
use grpc_compio::credentials::AuthInfo;
use grpc_compio::server::IncomingConnection;
use grpc_compio::transport::BoxedIo;
use grpc_compio::transport::Handshaken;
use grpc_compio::transport::ServerHandshaker;

use crate::error::AltsError;
use crate::handshake::ServerOptions;
use crate::handshaker_client::server_handshake;
use crate::handshaker_service::HandshakerService;
use crate::record::Side;
use crate::secure::failed;
use crate::secure::secure;

/// Secures a server's connections with ALTS: a [`ServerHandshaker`] for
/// [`Server::handshaker_with`](grpc_compio::server::Server::handshaker_with).
///
/// ```no_run
/// use grpc_compio::server::Server;
/// use grpc_compio_alts::AltsServer;
///
/// # fn run() -> Result<(), grpc_compio::transport::Error> {
/// let server = Server::builder().handshaker_with(AltsServer::new)?;
/// # drop(server);
/// # Ok(())
/// # }
/// ```
///
/// Handlers find the client's service account in the request's
/// [`AltsContext`](crate::AltsContext). A connection whose handshake fails
/// is closed. Settings and defaults as [`AltsClient`](crate::AltsClient)'s.
#[derive(Debug, Clone, Default)]
pub struct AltsServer {
    options: ServerOptions,
    service: HandshakerService,
}

impl AltsServer {
    /// ALTS with gRPC C++'s defaults: Google Cloud's handshaker service.
    pub fn new() -> Self {
        Self::default()
    }

    /// Asks the handshaker service at `address` (`host:port`, or a URI as
    /// [`Endpoint::from_shared`] takes) instead of Google Cloud's.
    ///
    /// # Errors
    ///
    /// [`AltsError::InvalidHandshakerAddress`] if `address` doesn't parse.
    pub fn handshaker_service_address(
        mut self,
        address: impl AsRef<str>,
    ) -> Result<Self, AltsError> {
        self.service = HandshakerService::at(address.as_ref())?;
        Ok(self)
    }

    /// Asks the handshaker service through `endpoint`, with its settings,
    /// instead of Google Cloud's.
    pub fn handshaker_endpoint(mut self, endpoint: Endpoint) -> Self {
        self.service = HandshakerService::endpoint_given(endpoint);
        self
    }

    /// The largest record frame this side accepts, negotiated down to the
    /// peer's. Default and most 1 MiB, least 16 KiB.
    pub fn max_frame_size(mut self, bytes: usize) -> Self {
        self.options.max_frame_size = crate::handshaker_service::frame_size(bytes);
        self
    }

    /// How many handshakes run at once on a core; more wait their turn.
    /// Default 100, as gRPC C++; at least 1.
    pub fn max_concurrent_handshakes(mut self, handshakes: usize) -> Self {
        self.options.max_concurrent_handshakes = handshakes.max(1);
        self
    }
}

impl ServerHandshaker for AltsServer {
    const AUTH_INFO: AuthInfo = AuthInfo::ALTS;

    async fn handshake(&self, io: BoxedIo, _: &IncomingConnection) -> io::Result<Handshaken> {
        let channel = self.service.channel()?;
        let (result, io) = server_handshake(channel, io, &self.options)
            .await
            .map_err(failed)?;
        secure(io, result, Side::Server)
    }
}
