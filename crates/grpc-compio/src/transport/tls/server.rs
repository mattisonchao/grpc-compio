//! A server's TLS: its settings, and the config built from them to accept.

use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rustls::KeyLog;
use rustls::ServerConfig;
use rustls::server::WebPkiClientVerifier;
use tokio::io::{AsyncRead, AsyncWrite};

use super::*;

/// TLS settings of a server, as tonic's.
///
/// ```
/// # use grpc_compio::transport::{Identity, ServerTlsConfig};
/// # fn f(cert: &[u8], key: &[u8]) {
/// let tls = ServerTlsConfig::new().identity(Identity::from_pem(cert, key));
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct ServerTlsConfig {
    identity: Option<Identity>,
    client_ca_root: Option<Certificate>,
    client_auth_optional: bool,
    timeout: Option<Duration>,
    provider: Option<Provider>,
    crls: Option<Crls>,
    spiffe: Option<SpiffeBundleMap>,
    key_log: Option<KeyLogTo>,
    rustls: Option<Arc<ServerConfig>>,
}

impl ServerTlsConfig {
    /// Settings with no identity yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Settings from a rustls config built elsewhere, for what the other
    /// settings can't say: protocol versions, cipher suites, a certificate
    /// resolver (`cert_resolver`, which can load the key pair on each
    /// handshake), a client certificate verifier of its own. Build it with
    /// the [`rustls`](crate::transport::rustls) this crate re-exports.
    ///
    /// grpc-compio uses a copy of `config` with only its ALPN list changed:
    /// `h2` (`h3` for HTTP/3) first, then the protocols `config` had. The
    /// handshake must still settle on gRPC's protocol, or the connection is
    /// refused. Peer certificates and the connection's security level are
    /// reported as with the other settings, and
    /// [`handshake_timeout`](Self::handshake_timeout) still applies.
    ///
    /// It replaces [`identity`](Self::identity),
    /// [`client_ca_root`](Self::client_ca_root),
    /// [`client_auth_optional`](Self::client_auth_optional) and
    /// [`certificate_provider`](Self::certificate_provider): setting any of
    /// them too makes
    /// [`Server::tls_config`](crate::server::Server::tls_config) fail.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use grpc_compio::transport::rustls;
    /// use grpc_compio::transport::ServerTlsConfig;
    ///
    /// # fn f(resolver: Arc<dyn rustls::server::ResolvesServerCert>) {
    /// // ring, the provider grpc-compio uses (deprecated in rustls 0.23.48).
    /// #[allow(deprecated)]
    /// let provider = Arc::new(rustls::crypto::ring::default_provider());
    /// let config = rustls::ServerConfig::builder_with_provider(provider)
    ///     .with_protocol_versions(&[&rustls::version::TLS13])
    ///     .unwrap()
    ///     .with_no_client_auth()
    ///     .with_cert_resolver(resolver);
    /// let tls = ServerTlsConfig::from_rustls(Arc::new(config));
    /// # }
    /// ```
    pub fn from_rustls(config: Arc<ServerConfig>) -> Self {
        ServerTlsConfig {
            rustls: Some(config),
            ..Self::default()
        }
    }

    /// The certificate and key the server presents. Required.
    pub fn identity(mut self, identity: Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Asks clients for a certificate and verifies it against `ca`: mutual
    /// TLS. A client without one is refused, unless
    /// [`client_auth_optional`](Self::client_auth_optional).
    pub fn client_ca_root(mut self, ca: Certificate) -> Self {
        self.client_ca_root = Some(ca);
        self
    }

    /// With [`client_ca_root`](Self::client_ca_root), also accepts clients
    /// that send no certificate. One that sends a certificate must still pass.
    pub fn client_auth_optional(mut self, optional: bool) -> Self {
        self.client_auth_optional = optional;
        self
    }

    /// How long a client has to finish the TLS handshake. Default (and
    /// `None`) 10 s. It runs first; the HTTP/2 handshake that follows has
    /// its own limit,
    /// [`Server::handshake_timeout`](crate::server::Server::handshake_timeout).
    pub fn handshake_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.timeout = timeout.into();
        self
    }

    /// Takes the identity, and the client CA when it has roots, from
    /// `provider`, whose material can change at runtime: certificate
    /// reloading. New connections use the provider's current material, and
    /// connections already open keep what they were made with. What the
    /// provider leaves out comes from [`identity`](Self::identity) and
    /// [`client_ca_root`](Self::client_ca_root).
    ///
    /// HTTP/3 servers use the material current when they start.
    pub fn certificate_provider(mut self, provider: Arc<dyn CertificateProvider>) -> Self {
        self.provider = Some(Provider(provider));
        self
    }

    /// Checks client certificates against the CRLs of `provider` (gRFC
    /// A69; gRPC C++'s `TlsCredentialsOptions::set_crl_provider`), which can
    /// change at runtime as [`certificate_provider`](Self::certificate_provider)
    /// material does.
    ///
    /// The whole chain is checked, not only the leaf. A revoked certificate
    /// fails the handshake. A certificate whose issuer has no CRL passes:
    /// gRFC A69 fails open on an unknown revocation status, as gRPC C++, and
    /// there is no option to fail closed. A CRL past its next update is
    /// still used. A CRL whose signature doesn't verify fails the handshakes
    /// of the certificates its issuer signed. Only applies with client
    /// certificates ([`client_ca_root`](Self::client_ca_root) or a
    /// [`spiffe_bundle_map`](Self::spiffe_bundle_map)).
    pub fn crl_provider(mut self, provider: Arc<dyn CrlProvider>) -> Self {
        self.crls = Some(Crls(provider));
        self
    }

    /// Verifies client certificates by their SPIFFE ID against `map`
    /// (gRFC A87), in place of [`client_ca_root`](Self::client_ca_root): see
    /// [`SpiffeBundleMap`]. Clients must send a certificate unless
    /// [`client_auth_optional`](Self::client_auth_optional). A
    /// [`certificate_provider`](Self::certificate_provider) whose material
    /// has a bundle map replaces this one.
    pub fn spiffe_bundle_map(mut self, map: SpiffeBundleMap) -> Self {
        self.spiffe = Some(map);
        self
    }

    /// Logs each connection's TLS secrets to the file the `SSLKEYLOGFILE`
    /// environment variable names, if it is set when the config is built:
    /// for decrypting captured traffic with Wireshark while debugging. Off by
    /// default. HTTP/3 connections are logged too.
    ///
    /// **Security:** anyone who can read the file can decrypt every
    /// connection it covers. Use it only while debugging, never in
    /// production. A file that can't be opened is skipped with a warning.
    pub fn use_key_log(mut self) -> Self {
        self.key_log = Some(KeyLogTo::Env);
        self
    }

    /// Logs each connection's TLS secrets to `path`, in the NSS key log
    /// format, as [`use_key_log`](Self::use_key_log) does with
    /// `SSLKEYLOGFILE`. The file is appended to and kept readable by its
    /// owner only (on Unix, an existing file open to others is made so).
    /// Building the config fails with [`Error::Tls`] if it can't
    /// be opened.
    ///
    /// **Security:** anyone who can read the file can decrypt every
    /// connection it covers. Use it only while debugging, never in
    /// production.
    pub fn key_log_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.key_log = Some(KeyLogTo::Path(path.into()));
        self
    }

    pub(crate) fn build(&self) -> Result<ServerTls, Error> {
        let key_log = self
            .key_log
            .as_ref()
            .map(KeyLogTo::open)
            .transpose()?
            .flatten();
        if let Some(config) = &self.rustls {
            if self.identity.is_some()
                || self.client_ca_root.is_some()
                || self.client_auth_optional
                || self.provider.is_some()
                || self.crls.is_some()
                || self.spiffe.is_some()
            {
                return Err(tls_error(
                    "a rustls server config replaces identity, client_ca_root, \
                     client_auth_optional, certificate_provider, crl_provider \
                     and spiffe_bundle_map",
                ));
            }
            let mut config = ServerConfig::clone(config);
            config.alpn_protocols = alpn_with(ALPN_H2, &config.alpn_protocols);
            if let Some(key_log) = key_log {
                config.key_log = key_log;
            }
            return Ok(ServerTls {
                source: Source::Fixed(Arc::new(config)),
                timeout: self.timeout.unwrap_or(DEFAULT_HANDSHAKE_TIMEOUT),
            });
        }
        let source = if self.provider.is_none() && self.crls.is_none() {
            Source::Fixed(Arc::new(self.rustls(
                &KeyMaterial::default(),
                &[],
                key_log.as_ref(),
            )?))
        } else {
            let settings = ServerTlsConfig {
                provider: None,
                crls: None,
                ..self.clone()
            };
            Source::Reloading(Arc::new(Reloading::new(
                self.provider.as_ref().map(|p| p.0.clone()),
                self.crls.as_ref().map(|c| c.0.clone()),
                move |material, crls| settings.rustls(material, crls, key_log.as_ref()),
            )?))
        };
        Ok(ServerTls {
            source,
            timeout: self.timeout.unwrap_or(DEFAULT_HANDSHAKE_TIMEOUT),
        })
    }

    /// The rustls config with the provider's `material` (what it leaves out
    /// coming from these settings), checking client certificates against
    /// `crls`.
    fn rustls(
        &self,
        material: &KeyMaterial,
        crls: &[Crl],
        key_log: Option<&Arc<dyn KeyLog>>,
    ) -> Result<ServerConfig, Error> {
        let identity = material
            .identity()
            .or(self.identity.as_ref())
            .ok_or_else(|| tls_error("a server needs an identity"))?;
        let (certs, key) = identity.parse()?;
        let provider = provider();
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?;
        let spiffe = material.spiffe_bundle_map().or(self.spiffe.as_ref());
        let client_ca = material.roots().or(self.client_ca_root.as_ref());
        let builder = match (spiffe, client_ca) {
            (Some(map), _) => builder.with_client_cert_verifier(Arc::new(
                spiffe::SpiffeClientVerifier::new(map, crls, self.client_auth_optional, provider)?,
            )),
            (None, None) => builder.with_no_client_auth(),
            (None, Some(ca)) => {
                let verifier =
                    WebPkiClientVerifier::builder_with_provider(Arc::new(ca.roots()?), provider)
                        .with_crls(crls.iter().map(|crl| crl.der().clone()))
                        .allow_unknown_revocation_status();
                let verifier = if self.client_auth_optional {
                    verifier.allow_unauthenticated()
                } else {
                    verifier
                };
                builder.with_client_cert_verifier(verifier.build().map_err(tls_error)?)
            }
        };
        let mut config = builder.with_single_cert(certs, key).map_err(tls_error)?;
        config.alpn_protocols = vec![ALPN_H2.to_vec()];
        if let Some(key_log) = key_log {
            config.key_log = key_log.clone();
        }
        Ok(config)
    }
}

/// A server's TLS, built once and shared: what a
/// [`ConnectionGate`](crate::server::__internal::ConnectionGate) gives the connections it
/// admits when TLS differs by connection, as xDS's filter chains have it
/// (gRFC A29, A36). Cheap to clone. With a
/// [`certificate_provider`](ServerTlsConfig::certificate_provider), it
/// follows the provider's changes.
#[derive(Clone, Debug)]
pub struct ServerTransportSecurity(pub(crate) ServerTls);

impl ServerTransportSecurity {
    /// Builds `config` now.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] as
    /// [`Server::tls_config`](crate::server::Server::tls_config).
    pub fn new(config: ServerTlsConfig) -> Result<Self, Error> {
        Ok(ServerTransportSecurity(config.build()?))
    }
}

/// A server's TLS, ready to accept.
#[derive(Clone)]
pub(crate) struct ServerTls {
    pub(super) source: Source<ServerConfig>,
    timeout: Duration,
}

impl fmt::Debug for ServerTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerTls")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl ServerTls {
    /// The rustls configuration, for QUIC, with ALPN `protocol` first instead
    /// of `h2`.
    #[cfg(feature = "http3")]
    pub(crate) fn rustls_config(&self, protocol: &[u8]) -> ServerConfig {
        let mut config = ServerConfig::clone(&self.source.current());
        config.alpn_protocols = alpn_with(protocol, &config.alpn_protocols);
        config
    }

    pub(crate) fn timeout(&self) -> Duration {
        self.timeout
    }

    /// The server's half of the handshake on `io`, then the ALPN check: a
    /// client that did not pick HTTP/2 is refused (grpc-go refuses it too).
    /// Also returns the client's certificates when it sent any.
    pub(crate) async fn accept<I>(
        &self,
        io: I,
    ) -> io::Result<(TlsIo<tokio_rustls::server::TlsStream<I>>, Option<PeerCerts>)>
    where
        I: AsyncRead + AsyncWrite + Unpin,
    {
        // `grpc.tls.handshake`, as on the client.
        #[cfg(compio_sim)]
        crate::rt::sim::fault::io_step(crate::rt::sim::fault::Site::TlsHandshake).await?;
        let acceptor = tokio_rustls::TlsAcceptor::from(self.source.current());
        let stream = acceptor.accept(io).await?;
        let session = stream.get_ref().1;
        require_h2(session.alpn_protocol())?;
        let certs = session.peer_certificates().map(owned_chain);
        Ok((TlsIo { inner: stream }, certs))
    }

    /// The handshake of a server that takes HTTP/1.1 as well: ALPN offers
    /// `http/1.1` after the configured protocols. Says which protocol the
    /// client picked: `Some(true)` for HTTP/1.1, `Some(false)` for HTTP/2,
    /// `None` when it picked none (the first bytes tell). A client that
    /// picked something else is refused.
    #[cfg(feature = "http1")]
    pub(crate) async fn accept_with_http1<I>(
        &self,
        io: I,
    ) -> io::Result<(
        TlsIo<tokio_rustls::server::TlsStream<I>>,
        Option<PeerCerts>,
        Option<bool>,
    )>
    where
        I: AsyncRead + AsyncWrite + Unpin,
    {
        // A copy per connection, as the configuration can be reloaded.
        let mut config = ServerConfig::clone(&self.source.current());
        config.alpn_protocols.push(ALPN_HTTP1.to_vec());
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let stream = acceptor.accept(io).await?;
        let session = stream.get_ref().1;
        let http1 = match session.alpn_protocol() {
            None => None,
            Some(ALPN_HTTP1) => Some(true),
            selected => {
                require_h2(selected)?;
                Some(false)
            }
        };
        let certs = session.peer_certificates().map(owned_chain);
        Ok((TlsIo { inner: stream }, certs, http1))
    }

    /// The handshake of a server that speaks HTTP/1.1 alone (an
    /// [`HttpServer`](crate::server::HttpServer)): ALPN offers `http/1.1`
    /// only. A client that names no protocol is taken as HTTP/1.1; one that
    /// asks only for others is refused in the handshake.
    #[cfg(feature = "http1")]
    pub(crate) async fn accept_http1_only<I>(
        &self,
        io: I,
    ) -> io::Result<(TlsIo<tokio_rustls::server::TlsStream<I>>, Option<PeerCerts>)>
    where
        I: AsyncRead + AsyncWrite + Unpin,
    {
        #[cfg(compio_sim)]
        crate::rt::sim::fault::io_step(crate::rt::sim::fault::Site::TlsHandshake).await?;
        let mut config = ServerConfig::clone(&self.source.current());
        config.alpn_protocols = vec![ALPN_HTTP1.to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let stream = acceptor.accept(io).await?;
        let certs = stream.get_ref().1.peer_certificates().map(owned_chain);
        Ok((TlsIo { inner: stream }, certs))
    }
}

impl<I> TlsIo<tokio_rustls::server::TlsStream<I>> {
    /// The session, for channelz.
    pub(crate) fn security(&self) -> crate::channelz::Security {
        security_of(self.inner.get_ref().1)
    }

    /// Whether the handshake resumed a session (gRFC A118).
    pub(crate) fn resumption(&self) -> &'static str {
        telemetry::resumption(self.inner.get_ref().1.handshake_kind())
    }
}
