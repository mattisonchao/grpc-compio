//! ALTS for channels: the client side of the handshake.

use std::io;

use grpc_compio::client::DialTarget;
use grpc_compio::client::Endpoint;
use grpc_compio::credentials::AuthInfo;
use grpc_compio::transport::BoxedIo;
use grpc_compio::transport::ClientHandshaker;
use grpc_compio::transport::Handshaken;

use crate::error::AltsError;
use crate::handshake::ClientOptions;
use crate::handshaker_client::client_handshake;
use crate::handshaker_service::HandshakerService;
use crate::record::Side;
use crate::secure::failed;
use crate::secure::secure;

/// Secures a channel's connections with ALTS: a
/// [`ClientHandshaker`] for
/// [`Endpoint::handshaker_with`](grpc_compio::client::Endpoint::handshaker_with).
///
/// ```no_run
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_alts::AltsClient;
///
/// # fn run() -> Result<(), grpc_compio::transport::Error> {
/// let alts = AltsClient::new().target_service_account("backend@my-project.iam.gserviceaccount.com");
/// let channel = Endpoint::from_static("http://backend.internal:50051")
///     .handshaker_with(move || alts.clone())?
///     .connect_lazy();
/// # drop(channel);
/// # Ok(())
/// # }
/// ```
///
/// Each connection runs its handshake through the ALTS handshaker service
/// (over one channel per core, which all its handshakes share): by default
/// Google Cloud's metadata server, which works only on Google Cloud
/// (elsewhere every dial fails, as in gRPC C++). A failed handshake fails
/// the dial with `UNAVAILABLE`, and the channel tries again after its
/// connect backoff.
#[derive(Debug, Clone, Default)]
pub struct AltsClient {
    options: ClientOptions,
    service: HandshakerService,
}

impl AltsClient {
    /// ALTS with gRPC C++'s defaults: any peer service account, Google
    /// Cloud's handshaker service.
    pub fn new() -> Self {
        Self::default()
    }

    /// Accepts only a peer that authenticates as `account`; called again,
    /// it accepts any of the accounts named. Without it, any peer is
    /// accepted.
    pub fn target_service_account(mut self, account: impl Into<String>) -> Self {
        self.options.target_service_accounts.push(account.into());
        self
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

impl ClientHandshaker for AltsClient {
    const AUTH_INFO: AuthInfo = AuthInfo::ALTS;

    async fn handshake(&self, io: BoxedIo, target: &DialTarget) -> io::Result<Handshaken> {
        let channel = self.service.channel()?;
        let mut options = self.options.clone();
        options.target_name = target
            .uri()
            .authority()
            .map(ToString::to_string)
            .unwrap_or_default();
        let (result, io) = client_handshake(channel, io, &options)
            .await
            .map_err(failed)?;
        secure(io, result, Side::Client)
    }
}
