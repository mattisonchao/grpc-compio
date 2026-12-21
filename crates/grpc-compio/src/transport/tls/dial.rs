//! A client's TLS once built: shared between endpoints, and ready to dial.

use std::fmt;
use std::io;
use std::sync::Arc;

use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};

use super::*;

/// A client's TLS, built once and shared: what an endpoint dials with when
/// its transport security comes from elsewhere, as xDS sets it per endpoint
/// (gRFC A29). Cheap to clone, and `Send + Sync`, so it can travel in
/// resolver updates and endpoint attributes.
///
/// Apply it with
/// [`Endpoint::transport_security`](crate::client::Endpoint::transport_security).
/// With a [`certificate_provider`](ClientTlsConfig::certificate_provider),
/// every endpoint it is applied to follows the provider's changes.
#[derive(Clone)]
pub struct TransportSecurity {
    pub(super) source: Source<ClientConfig>,
    domain_name: Option<String>,
    /// Whether the server is checked by host name (no `server_name_check`).
    checks_host_names: bool,
    /// `assume_http2`: a handshake without ALPN is HTTP/2.
    assume_http2: bool,
}

impl fmt::Debug for TransportSecurity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportSecurity")
            .field("domain_name", &self.domain_name)
            .finish_non_exhaustive()
    }
}

impl TransportSecurity {
    /// Builds `config` now.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] as
    /// [`Endpoint::tls_config`](crate::client::Endpoint::tls_config).
    pub fn new(config: ClientTlsConfig) -> Result<Self, Error> {
        Ok(TransportSecurity {
            source: config.source()?,
            checks_host_names: config.name_check.is_none(),
            assume_http2: config.assume_http2,
            domain_name: config.domain_name,
        })
    }

    /// Its identity: clones share it, separate builds don't.
    pub(crate) fn key(&self) -> usize {
        match &self.source {
            Source::Fixed(config) => Arc::as_ptr(config) as usize,
            Source::Reloading(reloading) => Arc::as_ptr(reloading) as *const () as usize,
        }
    }

    /// The TLS for dialing `host`.
    pub(crate) fn for_host(&self, host: &str) -> Result<ClientTls, Error> {
        let name = self.domain_name.as_deref().unwrap_or(host);
        let name = name.trim_start_matches('[').trim_end_matches(']');
        let server_name = ServerName::try_from(name.to_owned())
            .map_err(|e| tls_error(format!("invalid server name {name:?}: {e}")))?;
        Ok(ClientTls {
            source: self.source.clone(),
            server_name,
            checks_host_names: self.checks_host_names,
            assume_http2: self.assume_http2,
        })
    }
}

/// A client's TLS, ready to dial.
#[derive(Clone)]
pub(crate) struct ClientTls {
    pub(super) source: Source<ClientConfig>,
    pub(super) server_name: ServerName<'static>,
    checks_host_names: bool,
    assume_http2: bool,
}

impl fmt::Debug for ClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientTls")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "http3")]
impl ClientTls {
    /// The rustls configuration, for QUIC, with ALPN `protocol` first instead
    /// of `h2`.
    pub(crate) fn rustls_config(&self, protocol: &[u8]) -> ClientConfig {
        let mut config = ClientConfig::clone(&self.source.current());
        config.alpn_protocols = alpn_with(protocol, &config.alpn_protocols);
        config
    }

    /// The name the server's certificate must have.
    pub(crate) fn server_name(&self) -> &ServerName<'static> {
        &self.server_name
    }
}

impl ClientTls {
    /// Whether the handshake checks the server by host name, rather than by
    /// a `server_name_check` of its own.
    pub(crate) fn checks_host_names(&self) -> bool {
        self.checks_host_names
    }

    /// Whether a call may name `host` (its `:authority`'s host) on a
    /// connection this TLS secured, whose server sent `certs`: `host` is
    /// the name the handshake checked, or the server's certificate is valid
    /// for it too. As gRPC C++ checks a call's host.
    pub(crate) fn allows_host(&self, host: &str, certs: Option<&PeerCerts>) -> bool {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        if host.eq_ignore_ascii_case(&self.server_name.to_str()) {
            return true;
        }
        let Ok(name) = ServerName::try_from(host.to_owned()) else {
            return false;
        };
        let Some(leaf) = certs.and_then(|chain| chain.first()) else {
            return false;
        };
        let Ok(leaf) = rustls::server::ParsedCertificate::try_from(leaf) else {
            return false;
        };
        rustls::client::verify_server_name(&leaf, &name).is_ok()
    }

    /// The client's half of the handshake on `io`, then the ALPN check: a
    /// server that did not pick HTTP/2 fails the dial, as in grpc-go. With
    /// `assume_http2`, a server that picked nothing passes. Also
    /// returns the server's certificates.
    pub(crate) async fn connect<I>(
        &self,
        io: I,
    ) -> io::Result<(TlsIo<tokio_rustls::client::TlsStream<I>>, Option<PeerCerts>)>
    where
        I: AsyncRead + AsyncWrite + Unpin,
    {
        // `grpc.tls.handshake`: under compio-sim a fault rule can fail, delay
        // or stall the handshake.
        #[cfg(compio_sim)]
        crate::rt::sim::fault::io_step(crate::rt::sim::fault::Site::TlsHandshake).await?;
        let connector = tokio_rustls::TlsConnector::from(self.source.current());
        let stream = connector.connect(self.server_name.clone(), io).await?;
        let session = stream.get_ref().1;
        match session.alpn_protocol() {
            None if self.assume_http2 => {}
            selected => require_h2(selected)?,
        }
        let certs = session.peer_certificates().map(owned_chain);
        Ok((TlsIo { inner: stream }, certs))
    }
}

impl<I> TlsIo<tokio_rustls::client::TlsStream<I>> {
    /// The session, for channelz.
    pub(crate) fn security(&self) -> crate::channelz::Security {
        security_of(self.inner.get_ref().1)
    }

    /// Whether the handshake resumed a session (gRFC A118).
    pub(crate) fn resumption(&self) -> &'static str {
        telemetry::resumption(self.inner.get_ref().1.handshake_kind())
    }
}
