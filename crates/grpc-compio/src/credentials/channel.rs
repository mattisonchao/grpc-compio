//! Channel credentials: how a client secures its connections, combined
//! with the call credentials each call carries.

use std::fmt;

use super::call::{CallCredentials, CallCredentialsList};

/// How a channel secures its connections, and the call credentials every
/// call on it carries: gRPC's channel credentials, and composite
/// credentials when combined with call credentials.
///
/// Give them to an endpoint with
/// [`Endpoint::credentials`](crate::client::Endpoint::credentials).
///
/// ```
/// # #[cfg(feature = "tls")] {
/// use grpc_compio::client::Endpoint;
/// use grpc_compio::credentials::{BearerToken, ChannelCredentials};
/// use grpc_compio::transport::{Certificate, ClientTlsConfig};
///
/// # fn f(ca: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
/// let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca));
/// let credentials = ChannelCredentials::tls(tls)
///     .call_credentials(BearerToken::new("secret")?);
/// let endpoint = Endpoint::from_static("https://example.com").credentials(credentials)?;
/// # Ok(()) }
/// # }
/// ```
#[derive(Clone)]
pub struct ChannelCredentials {
    pub(crate) kind: Kind,
    pub(crate) calls: CallCredentialsList,
    /// Secures connections to addresses marked `AltHandshake`.
    pub(crate) marked: Option<crate::transport::handshake::ClientHandshakerSource>,
}

#[derive(Clone, Debug)]
pub(crate) enum Kind {
    Insecure,
    #[cfg(feature = "tls")]
    Tls(Box<crate::transport::ClientTlsConfig>),
    Local,
}

impl fmt::Debug for ChannelCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelCredentials")
            .field("kind", &self.kind)
            .field("calls", &self.calls)
            .field("marked", &self.marked)
            .finish()
    }
}

impl ChannelCredentials {
    fn of(kind: Kind) -> Self {
        ChannelCredentials {
            kind,
            calls: CallCredentialsList::default(),
            marked: None,
        }
    }

    /// Plaintext: no TLS.
    pub fn insecure() -> Self {
        Self::of(Kind::Insecure)
    }

    /// TLS with `config`.
    #[cfg(feature = "tls")]
    pub fn tls(config: crate::transport::ClientTlsConfig) -> Self {
        Self::of(Kind::Tls(Box::new(config)))
    }

    /// Local credentials: connects only to peers on this machine, over a
    /// Unix domain socket, an in-process transport or a loopback address,
    /// and fails the dial to any other address with `Unavailable`.
    ///
    /// Connections over Unix sockets and in-process transports count as
    /// private, so call credentials that need transport security are sent
    /// over them; loopback TCP has no security, as in gRPC.
    pub fn local() -> Self {
        Self::of(Kind::Local)
    }

    /// Adds call credentials that every call on the channel carries. Call
    /// again to add more; they are asked in the order they were added.
    /// Each channel gets its own clone.
    pub fn call_credentials<C>(mut self, credentials: C) -> Self
    where
        C: CallCredentials + Clone + Send + Sync,
    {
        self.calls.push(credentials);
        self
    }

    /// Adds call credentials that `make` makes for each channel, on its
    /// core: see
    /// [`Endpoint::call_credentials_with`](crate::client::Endpoint::call_credentials_with).
    pub fn call_credentials_with<C, F>(mut self, make: F) -> Self
    where
        C: CallCredentials,
        F: Fn() -> C + Send + Sync + 'static,
    {
        self.calls.push_with(make);
        self
    }

    /// Secures connections to addresses marked
    /// [`AltHandshake`](crate::client::lb::AltHandshake) with the handshaker
    /// `make` builds on the dialing core, once for each connection; other
    /// addresses as these credentials say (TLS). gRPC C++'s Google default
    /// credentials, which secure grpclb and most xDS backends with ALTS.
    ///
    /// Marked addresses get subchannels of their own; their connections'
    /// [`AuthInfo`](crate::credentials::AuthInfo) is the handshaker's
    /// [`AUTH_INFO`](crate::transport::ClientHandshaker::AUTH_INFO), which
    /// call credentials see in
    /// [`RequestInfo::auth_type`](crate::credentials::RequestInfo::auth_type).
    /// Calling it again replaces the handshaker.
    ///
    /// An endpoint that also has
    /// [`Endpoint::handshaker_with`](crate::client::Endpoint::handshaker_with)
    /// refuses these credentials with
    /// [`Error::Config`](crate::transport::Error::Config), and the other way
    /// round.
    pub fn handshaker_for_marked<H, F>(mut self, make: F) -> Self
    where
        H: crate::transport::ClientHandshaker,
        F: Fn() -> H + Send + Sync + 'static,
    {
        self.marked = Some(crate::transport::handshake::ClientHandshakerSource::client(
            make,
        ));
        self
    }
}
