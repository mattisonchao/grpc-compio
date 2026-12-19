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
///     .with_call_credentials(BearerToken::new("secret")?);
/// let endpoint = Endpoint::from_static("https://example.com").credentials(credentials)?;
/// # Ok(()) }
/// # }
/// ```
#[derive(Clone)]
pub struct ChannelCredentials {
    pub(crate) kind: Kind,
    pub(crate) calls: CallCredentialsList,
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
            .finish()
    }
}

impl ChannelCredentials {
    fn of(kind: Kind) -> Self {
        ChannelCredentials {
            kind,
            calls: CallCredentialsList::default(),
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
    pub fn with_call_credentials<C>(mut self, credentials: C) -> Self
    where
        C: CallCredentials + Clone + Send + Sync,
    {
        self.calls.push(credentials);
        self
    }

    /// Adds call credentials that `make` makes for each channel, on its
    /// core: see
    /// [`Endpoint::call_credentials_with`](crate::client::Endpoint::call_credentials_with).
    pub fn with_call_credentials_from<C, F>(mut self, make: F) -> Self
    where
        C: CallCredentials,
        F: Fn() -> C + Send + Sync + 'static,
    {
        self.calls.push_with(make);
        self
    }
}
