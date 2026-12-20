//! TLS on rustls (ring provider), for the server and the client.
//!
//! rustls works on bytes only, so TLS runs over
//! [`rt::TcpStream`](crate::rt::TcpStream) through tokio-rustls, the same on
//! compio and on compio-sim.

use std::fmt;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
#[cfg(feature = "server")]
use std::time::Duration;

#[cfg(feature = "client")]
use rustls::ClientConfig;
use rustls::KeyLog;
use rustls::RootCertStore;
#[cfg(feature = "server")]
use rustls::ServerConfig;
#[cfg(feature = "client")]
use rustls::pki_types::ServerName;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
#[cfg(feature = "server")]
use rustls::server::WebPkiClientVerifier;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::Error;

mod crl;
mod key_log;
mod reload;
#[cfg(feature = "client")]
mod roots;
mod spiffe;
pub(crate) mod telemetry;
#[cfg(all(test, feature = "client", feature = "server"))]
mod tls_tests;
#[cfg(feature = "client")]
mod verify;

pub use crl::{
    Crl, CrlProvider, DirectoryCrlProvider, DirectoryCrlProviderBuilder, StaticCrlProvider,
};
use key_log::KeyLogTo;
use reload::Reloading;
pub use reload::{
    CertificateProvider, CertificateStore, KeyMaterial, PemFileWatcher, PemFileWatcherBuilder,
};
pub use spiffe::SpiffeBundleMap;
#[cfg(feature = "client")]
pub use verify::{SanMatchers, ServerNameCheck, SubjectAltNames};

/// A certificate provider, in a config that is `Debug` and `Clone`.
#[derive(Clone)]
struct Provider(Arc<dyn CertificateProvider>);

impl fmt::Debug for Provider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CertificateProvider")
    }
}

/// A CRL provider, in a config that is `Debug` and `Clone`.
#[derive(Clone)]
struct Crls(Arc<dyn CrlProvider>);

impl fmt::Debug for Crls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CrlProvider")
    }
}

/// The webpki verifier of a server's certificate against `roots`, checking
/// `crls` as gRFC A69 does: the whole chain, and a certificate whose
/// issuer has no CRL passes.
#[cfg(feature = "client")]
fn server_verifier(
    roots: Arc<RootCertStore>,
    crls: &[Crl],
    provider: Arc<rustls::crypto::CryptoProvider>,
) -> Result<Arc<rustls::client::WebPkiServerVerifier>, Error> {
    rustls::client::WebPkiServerVerifier::builder_with_provider(roots, provider)
        .with_crls(crls.iter().map(|crl| crl.der().clone()))
        .allow_unknown_revocation_status()
        .build()
        .map_err(tls_error)
}

/// A rustls config: fixed, or rebuilt when a provider's material changes.
enum Source<C> {
    Fixed(Arc<C>),
    Reloading(Arc<Reloading<C>>),
}

impl<C> Clone for Source<C> {
    fn clone(&self) -> Self {
        match self {
            Source::Fixed(config) => Source::Fixed(config.clone()),
            Source::Reloading(reloading) => Source::Reloading(reloading.clone()),
        }
    }
}

impl<C> Source<C> {
    /// The config for a new handshake.
    fn current(&self) -> Arc<C> {
        match self {
            Source::Fixed(config) => config.clone(),
            Source::Reloading(reloading) => reloading.current(),
        }
    }
}

/// The only application protocol gRPC speaks over TLS.
const ALPN_H2: &[u8] = b"h2";

/// `protocols` with `ours` first, then the others the config had (an ALPN
/// list from a user's own rustls config), without gRPC's two. The
/// handshake must still settle on `ours`: the peer is refused otherwise.
fn alpn_with(ours: &[u8], protocols: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut out = vec![ours.to_vec()];
    out.extend(
        protocols
            .iter()
            .filter(|p| p.as_slice() != b"h2" && p.as_slice() != b"h3")
            .cloned(),
    );
    out
}

/// What grpc-go reports when the peer didn't select HTTP/2 with ALPN.
pub(crate) const MISSING_ALPN: &str =
    "credentials: cannot check peer: missing selected ALPN property";

/// How long a client has to finish the TLS handshake. Default 10 s.
#[cfg(feature = "server")]
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The peer's certificate chain, leaf first, as the server got it in the TLS
/// handshake.
pub(crate) type PeerCerts = Arc<Vec<CertificateDer<'static>>>;

/// The rustls provider of every config grpc-compio builds, under
/// `tls-aws-lc`: aws-lc-rs, which offers the post-quantum hybrid
/// X25519MLKEM768 first, and builds for FIPS with rustls's `fips` feature.
#[cfg(feature = "tls-aws-lc")]
pub(crate) fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// The rustls provider of every config grpc-compio builds, under `tls`
/// alone: ring. rustls 0.23.48 deprecated it because ring has no
/// post-quantum key exchange; `tls` keeps it because it builds without
/// aws-lc's C toolchain (`tls-aws-lc` selects aws-lc-rs).
#[cfg(not(feature = "tls-aws-lc"))]
#[allow(deprecated)]
pub(crate) fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn tls_error(message: impl fmt::Display) -> Error {
    Error::Tls(message.to_string())
}

/// A PEM-encoded X.509 certificate, or several: a chain or a set of roots.
#[derive(Debug, Clone)]
pub struct Certificate {
    pem: Vec<u8>,
}

impl Certificate {
    /// Certificates from PEM.
    pub fn from_pem(pem: impl AsRef<[u8]>) -> Self {
        Certificate {
            pem: pem.as_ref().to_vec(),
        }
    }

    /// The PEM text.
    pub fn get_ref(&self) -> &[u8] {
        &self.pem
    }

    fn parse(&self) -> Result<Vec<CertificateDer<'static>>, Error> {
        let certs = CertificateDer::pem_slice_iter(&self.pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| tls_error(format!("invalid certificate PEM: {e}")))?;
        if certs.is_empty() {
            return Err(tls_error("no certificate in PEM"));
        }
        Ok(certs)
    }

    fn roots(&self) -> Result<RootCertStore, Error> {
        let mut roots = RootCertStore::empty();
        for cert in self.parse()? {
            roots
                .add(cert)
                .map_err(|e| tls_error(format!("invalid CA certificate: {e}")))?;
        }
        Ok(roots)
    }
}

/// A certificate chain and its private key, in PEM: what a server presents,
/// or a client for mutual TLS.
#[derive(Clone)]
pub struct Identity {
    cert: Certificate,
    key: Vec<u8>,
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Identity")
            .field("cert", &self.cert)
            .finish_non_exhaustive()
    }
}

impl Identity {
    /// An identity from a PEM certificate chain (leaf first) and a PEM
    /// private key (PKCS#8, PKCS#1 or SEC1).
    pub fn from_pem(cert: impl AsRef<[u8]>, key: impl AsRef<[u8]>) -> Self {
        Identity {
            cert: Certificate::from_pem(cert),
            key: key.as_ref().to_vec(),
        }
    }

    fn parse(&self) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), Error> {
        let certs = self.cert.parse()?;
        let key = PrivateKeyDer::from_pem_slice(&self.key)
            .map_err(|e| tls_error(format!("invalid private key PEM: {e}")))?;
        Ok((certs, key))
    }
}

/// TLS settings of a server, as tonic's.
///
/// ```
/// # use grpc_compio::transport::{Identity, ServerTlsConfig};
/// # fn f(cert: &[u8], key: &[u8]) {
/// let tls = ServerTlsConfig::new().identity(Identity::from_pem(cert, key));
/// # }
/// ```
#[cfg(feature = "server")]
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

#[cfg(feature = "server")]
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
/// [`ConnectionGate`](crate::server::ConnectionGate) gives the connections it
/// admits when TLS differs by connection, as xDS's filter chains have it
/// (gRFC A29, A36). Cheap to clone. With a
/// [`certificate_provider`](ServerTlsConfig::certificate_provider), it
/// follows the provider's changes.
#[cfg(feature = "server")]
#[derive(Clone, Debug)]
pub struct ServerTransportSecurity(pub(crate) ServerTls);

#[cfg(feature = "server")]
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
#[cfg(feature = "server")]
#[derive(Clone)]
pub(crate) struct ServerTls {
    source: Source<ServerConfig>,
    timeout: Duration,
}

#[cfg(feature = "server")]
impl fmt::Debug for ServerTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerTls")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "server")]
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
}

/// ALPN's name for HTTP/1.1.
#[cfg(feature = "http1")]
const ALPN_HTTP1: &[u8] = b"http/1.1";

/// A certificate chain the peer sent, kept past its TLS session.
pub(crate) fn owned_chain(chain: &[CertificateDer<'_>]) -> PeerCerts {
    Arc::new(chain.iter().map(|cert| cert.clone().into_owned()).collect())
}

/// Fails unless the handshake settled on HTTP/2.
fn require_h2(selected: Option<&[u8]>) -> io::Result<()> {
    if selected == Some(ALPN_H2) {
        Ok(())
    } else {
        Err(io::Error::new(io::ErrorKind::InvalidData, MISSING_ALPN))
    }
}

/// A TLS stream whose reads end cleanly when the peer just closes the
/// connection.
///
/// rustls reports a close without `close_notify` as `UnexpectedEof`;
/// gRPC peers (Go's among them) treat it as the end of the stream, and so
/// does this, so h2 sees a closed connection rather than an I/O error.
#[derive(Debug)]
pub(crate) struct TlsIo<S> {
    inner: S,
}

impl<S: AsyncRead + Unpin> AsyncRead for TlsIo<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let read = ready!(Pin::new(&mut self.inner).poll_read(cx, out));
        Poll::Ready(match read {
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(()),
            other => other,
        })
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for TlsIo<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// TLS settings of a client, as tonic's.
///
/// ```
/// # use grpc_compio::transport::{Certificate, ClientTlsConfig};
/// # fn f(ca: &[u8]) {
/// let tls = ClientTlsConfig::new()
///     .ca_certificate(Certificate::from_pem(ca))
///     .domain_name("example.com");
/// # }
/// ```
///
/// # Trust roots
///
/// The client trusts the roots it is given:
/// [`ca_certificate`](Self::ca_certificate), [`with_native_roots`](Self::with_native_roots),
/// `with_webpki_roots` (the `tls-webpki-roots` feature) and a
/// [`certificate_provider`](Self::certificate_provider)'s roots. Given none,
/// it trusts gRPC's default roots, as gRPC C++ does: the first of
///
/// 1. the PEM file named by the `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`
///    environment variable,
/// 2. the operating system's trust store, unless
///    `GRPC_NOT_USE_SYSTEM_SSL_ROOTS` is `true`,
/// 3. Mozilla's roots bundled by the `tls-webpki-roots` feature,
///
/// that has certificates, chosen once per process.
/// [`default_roots(false)`](Self::default_roots) turns this off: a client
/// given no roots then fails to build.
#[cfg(feature = "client")]
#[derive(Debug, Clone, Default)]
pub struct ClientTlsConfig {
    domain_name: Option<String>,
    cas: Vec<Certificate>,
    native_roots: bool,
    #[cfg(feature = "tls-webpki-roots")]
    webpki_roots: bool,
    /// `default_roots(false)`.
    no_default_roots: bool,
    key_log: Option<KeyLogTo>,
    identity: Option<Identity>,
    provider: Option<Provider>,
    name_check: Option<NameCheck>,
    crls: Option<Crls>,
    spiffe: Option<SpiffeBundleMap>,
    assume_http2: bool,
    rustls: Option<Arc<ClientConfig>>,
    /// `send_sni(false)`.
    no_sni: bool,
}

/// A server name check, in a config that is `Debug` and `Clone`.
#[cfg(feature = "client")]
#[derive(Clone)]
struct NameCheck(Arc<dyn ServerNameCheck>);

#[cfg(feature = "client")]
impl fmt::Debug for NameCheck {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ServerNameCheck")
    }
}

/// A client's TLS, built once and shared: what an endpoint dials with when
/// its transport security comes from elsewhere, as xDS sets it per endpoint
/// (gRFC A29). Cheap to clone, and `Send + Sync`, so it can travel in
/// resolver updates and endpoint attributes.
///
/// Apply it with
/// [`Endpoint::transport_security`](crate::client::Endpoint::transport_security).
/// With a [`certificate_provider`](ClientTlsConfig::certificate_provider),
/// every endpoint it is applied to follows the provider's changes.
#[cfg(feature = "client")]
#[derive(Clone)]
pub struct TransportSecurity {
    source: Source<ClientConfig>,
    domain_name: Option<String>,
    /// Whether the server is checked by host name (no `server_name_check`).
    checks_host_names: bool,
    /// `assume_http2`: a handshake without ALPN is HTTP/2.
    assume_http2: bool,
}

#[cfg(feature = "client")]
impl fmt::Debug for TransportSecurity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportSecurity")
            .field("domain_name", &self.domain_name)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "client")]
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

#[cfg(feature = "client")]
impl ClientTlsConfig {
    /// Settings with no roots given yet: the client trusts the
    /// [default roots](Self#trust-roots) until it is given some.
    pub fn new() -> Self {
        Self::default()
    }

    /// Settings from a rustls config built elsewhere, for what the other
    /// settings can't say: protocol versions, cipher suites, a server
    /// certificate verifier of its own (one that skips verification, for
    /// tests), a client certificate resolver. Build it with the
    /// [`rustls`](crate::transport::rustls) this crate re-exports.
    ///
    /// grpc-compio uses a copy of `config` with only its ALPN list changed:
    /// `h2` (`h3` for HTTP/3) first, then the protocols `config` had. The
    /// server must still select gRPC's protocol, or the dial fails. (Or
    /// select none, with [`assume_http2`](Self::assume_http2).) The
    /// server name sent as SNI and checked by `config`'s verifier is
    /// [`domain_name`](Self::domain_name), else the endpoint's host. Peer
    /// certificates and the connection's security level are reported as with
    /// the other settings, and [`use_key_log`](Self::use_key_log) and
    /// [`key_log_path`](Self::key_log_path) still apply.
    ///
    /// It replaces [`ca_certificate`](Self::ca_certificate),
    /// [`with_native_roots`](Self::with_native_roots), `with_webpki_roots`, the
    /// default roots, [`identity`](Self::identity),
    /// [`certificate_provider`](Self::certificate_provider) and
    /// [`server_name_check`](Self::server_name_check): setting any of them
    /// too makes
    /// [`Endpoint::tls_config`](crate::client::Endpoint::tls_config) fail.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use grpc_compio::transport::rustls;
    /// use grpc_compio::transport::ClientTlsConfig;
    ///
    /// # fn f(roots: rustls::RootCertStore) {
    /// // ring, the provider grpc-compio uses (deprecated in rustls 0.23.48).
    /// #[allow(deprecated)]
    /// let provider = Arc::new(rustls::crypto::ring::default_provider());
    /// let config = rustls::ClientConfig::builder_with_provider(provider)
    ///     .with_protocol_versions(&[&rustls::version::TLS12, &rustls::version::TLS13])
    ///     .unwrap()
    ///     .with_root_certificates(roots)
    ///     .with_no_client_auth();
    /// let tls = ClientTlsConfig::from_rustls(Arc::new(config)).domain_name("example.com");
    /// # }
    /// ```
    pub fn from_rustls(config: Arc<ClientConfig>) -> Self {
        ClientTlsConfig {
            rustls: Some(config),
            ..Self::default()
        }
    }

    /// The name to verify the server's certificate against, and to send as
    /// SNI. Default: the endpoint's host.
    pub fn domain_name(mut self, domain_name: impl Into<String>) -> Self {
        self.domain_name = Some(domain_name.into());
        self
    }

    /// Whether to send the server name as SNI in the handshake. Default:
    /// true. The certificate is still checked against the name (or by the
    /// [`server_name_check`](Self::server_name_check)). xDS turns it off
    /// when no SNI applies (gRFC A101).
    pub fn send_sni(mut self, send: bool) -> Self {
        self.no_sni = !send;
        self
    }

    /// Trusts the CA certificates in `ca`. Call again to add more. The
    /// client then trusts only the roots it is given, not the
    /// [default roots](Self#trust-roots).
    pub fn ca_certificate(mut self, ca: Certificate) -> Self {
        self.cas.push(ca);
        self
    }

    /// The certificate and key the client presents, for mutual TLS.
    pub fn identity(mut self, identity: Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Also trusts the operating system's CA certificates (its trust store,
    /// as gRPC's system root certificates are). They are loaded once per
    /// process, the first time a config needs them.
    ///
    /// A trust store that can't be read or has no certificates adds none,
    /// with a warning; building the config fails with [`Error::Tls`] only
    /// when that leaves it no roots at all.
    /// tonic's name, so a no-argument method rather than a `bool`.
    pub fn with_native_roots(mut self) -> Self {
        self.native_roots = true;
        self
    }

    /// Also trusts every set of roots this build has: the operating
    /// system's ([`with_native_roots`](Self::with_native_roots)), and
    /// Mozilla's with the `tls-webpki-roots` feature
    /// ([`with_webpki_roots`](Self::with_webpki_roots)). As tonic's.
    pub fn with_enabled_roots(mut self) -> Self {
        self.native_roots = true;
        #[cfg(feature = "tls-webpki-roots")]
        {
            self.webpki_roots = true;
        }
        self
    }

    /// Also trusts Mozilla's root certificates, bundled into the binary by
    /// the `tls-webpki-roots` feature: for hosts without an OS trust store,
    /// such as minimal containers. They are as current as the
    /// `webpki-roots` crate the binary was built with.
    #[cfg(feature = "tls-webpki-roots")]
    pub fn with_webpki_roots(mut self) -> Self {
        self.webpki_roots = true;
        self
    }

    /// Whether a client given no roots trusts gRPC's
    /// [default roots](Self#trust-roots). Default `true`. With `false`, the
    /// client trusts only the roots it is given, and building it fails with
    /// [`Error::Tls`] when there are none (or, with a
    /// [`certificate_provider`](Self::certificate_provider), when the
    /// provider's material has none): for a client that must never fall
    /// back to public CAs.
    pub fn default_roots(mut self, enabled: bool) -> Self {
        self.no_default_roots = !enabled;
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

    /// Takes CA certificates to trust (on top of
    /// [`ca_certificate`](Self::ca_certificate)'s) and the client's identity
    /// from `provider`, whose material can change at runtime: certificate
    /// reloading. New connections use the provider's current material, and
    /// connections already open keep what they were made with. An identity
    /// the provider leaves out comes from [`identity`](Self::identity).
    ///
    /// HTTP/3 connections use the material current when the endpoint is
    /// configured.
    pub fn certificate_provider(mut self, provider: Arc<dyn CertificateProvider>) -> Self {
        self.provider = Some(Provider(provider));
        self
    }

    /// Checks the server's certificate with `check` instead of against the
    /// host name (or [`domain_name`](Self::domain_name), which is then only
    /// sent as SNI). The chain must still lead to a trusted CA. For xDS's
    /// SAN matchers, use [`SanMatchers`].
    pub fn server_name_check(mut self, check: impl ServerNameCheck) -> Self {
        self.name_check = Some(NameCheck(Arc::new(check)));
        self
    }

    /// Treats a TLS connection whose server selected no protocol with ALPN
    /// as HTTP/2, as tonic's option of the same name: for servers, or load
    /// balancers that end TLS, that don't support ALPN. The client still
    /// offers `h2`, and a server that selects another protocol still fails
    /// the dial. Default off: the server must select `h2`, as in grpc-go and
    /// gRPC C++. HTTP/3 always negotiates `h3`.
    pub fn assume_http2(mut self, assume_http2: bool) -> Self {
        self.assume_http2 = assume_http2;
        self
    }

    /// Checks the server's certificate against the CRLs of `provider`
    /// (gRFC A69), which can change at runtime. As
    /// [`ServerTlsConfig::crl_provider`]: the whole chain is checked, a
    /// revoked certificate fails the dial, and a certificate whose issuer
    /// has no CRL passes (A69 fails open, as gRPC C++).
    pub fn crl_provider(mut self, provider: Arc<dyn CrlProvider>) -> Self {
        self.crls = Some(Crls(provider));
        self
    }

    /// Verifies the server's certificate by its SPIFFE ID against `map`
    /// (gRFC A87), in place of every other root: see [`SpiffeBundleMap`].
    /// The host name (or [`domain_name`](Self::domain_name)) is still
    /// checked against the certificate, as in gRPC C++; an SVID usually
    /// carries only its SPIFFE ID, so pair this with a
    /// [`server_name_check`](Self::server_name_check) that accepts it. A
    /// [`certificate_provider`](Self::certificate_provider) whose material
    /// has a bundle map replaces this one.
    pub fn spiffe_bundle_map(mut self, map: SpiffeBundleMap) -> Self {
        self.spiffe = Some(map);
        self
    }

    /// The settings for dialing `host`.
    pub(crate) fn build(&self, host: &str) -> Result<ClientTls, Error> {
        TransportSecurity::new(self.clone())?.for_host(host)
    }

    /// The rustls config, fixed or reloading.
    fn source(&self) -> Result<Source<ClientConfig>, Error> {
        let key_log = self
            .key_log
            .as_ref()
            .map(KeyLogTo::open)
            .transpose()?
            .flatten();
        if let Some(config) = &self.rustls {
            if !self.cas.is_empty()
                || self.native_roots
                || self.webpki_roots()
                || self.no_default_roots
                || self.identity.is_some()
                || self.provider.is_some()
                || self.name_check.is_some()
                || self.crls.is_some()
                || self.spiffe.is_some()
            {
                return Err(tls_error(
                    "a rustls client config replaces ca_certificate, native_roots, \
                     with_webpki_roots, default_roots, identity, \
                     certificate_provider, server_name_check, crl_provider \
                     and spiffe_bundle_map",
                ));
            }
            let mut config = ClientConfig::clone(config);
            config.alpn_protocols = alpn_with(ALPN_H2, &config.alpn_protocols);
            if self.no_sni {
                config.enable_sni = false;
            }
            if let Some(key_log) = key_log {
                config.key_log = key_log;
            }
            return Ok(Source::Fixed(Arc::new(config)));
        }
        if self.provider.is_none() && self.crls.is_none() {
            return Ok(Source::Fixed(Arc::new(self.rustls(
                &KeyMaterial::default(),
                &[],
                key_log.as_ref(),
            )?)));
        }
        let settings = ClientTlsConfig {
            provider: None,
            crls: None,
            ..self.clone()
        };
        Ok(Source::Reloading(Arc::new(Reloading::new(
            self.provider.as_ref().map(|p| p.0.clone()),
            self.crls.as_ref().map(|c| c.0.clone()),
            move |material, crls| settings.rustls(material, crls, key_log.as_ref()),
        )?)))
    }

    /// The roots to trust: the configured roots and `more_roots` (or the
    /// default roots, given none).
    fn roots(&self, more_roots: Option<&Certificate>) -> Result<RootCertStore, Error> {
        let mut roots = RootCertStore::empty();
        for ca in self.cas.iter().chain(more_roots) {
            roots.roots.extend(ca.roots()?.roots);
        }
        // What was tried and gave nothing, for the error when no roots are
        // left.
        let mut tried = Vec::new();
        if self.native_roots {
            match native_roots() {
                Ok(certs) => {
                    for cert in certs {
                        // Certificates rustls can't use are skipped, as the
                        // OS would.
                        let _ = roots.add(cert.clone());
                    }
                }
                // Not an error while other roots are given: a minimal
                // container has no OS store, and its other roots still work.
                Err(error) => {
                    tracing::warn!(%error, "native_roots: no roots from the OS trust store");
                    tried.push(error.to_string());
                }
            }
        }
        #[cfg(feature = "tls-webpki-roots")]
        if self.webpki_roots {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        let given = !self.cas.is_empty()
            || more_roots.is_some()
            || self.native_roots
            || self.webpki_roots();
        if !given && !self.no_default_roots {
            roots.extend(roots::default_roots()?.roots.iter().cloned());
        }
        if roots.is_empty() {
            if !given {
                tried.push("default roots are off".to_owned());
            } else if tried.is_empty() {
                tried.push("the given roots have no usable certificate".to_owned());
            }
            return Err(tls_error(format!(
                "no trust roots: {}; a client needs a CA certificate",
                tried.join("; ")
            )));
        }
        Ok(roots)
    }

    /// The rustls config with the provider's `material` (what it leaves out
    /// coming from these settings), checking the server against `crls`.
    fn rustls(
        &self,
        material: &KeyMaterial,
        crls: &[Crl],
        key_log: Option<&Arc<dyn KeyLog>>,
    ) -> Result<ClientConfig, Error> {
        let provider = provider();
        let verifier: Arc<dyn rustls::client::danger::ServerCertVerifier> =
            match material.spiffe_bundle_map().or(self.spiffe.as_ref()) {
                Some(map) => Arc::new(spiffe::SpiffeServerVerifier::new(
                    map,
                    crls,
                    provider.clone(),
                )?),
                None => server_verifier(
                    Arc::new(self.roots(material.roots())?),
                    crls,
                    provider.clone(),
                )?,
            };
        let verifier: Arc<dyn rustls::client::danger::ServerCertVerifier> = match &self.name_check {
            None => verifier,
            Some(NameCheck(check)) => {
                Arc::new(verify::NameCheckVerifier::new(verifier, check.clone()))
            }
        };
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        let identity = material.identity().or(self.identity.as_ref());
        let mut config = match identity {
            None => builder.with_no_client_auth(),
            Some(identity) => {
                let (certs, key) = identity.parse()?;
                builder
                    .with_client_auth_cert(certs, key)
                    .map_err(tls_error)?
            }
        };
        config.alpn_protocols = vec![ALPN_H2.to_vec()];
        config.enable_sni = !self.no_sni;
        if let Some(key_log) = key_log {
            config.key_log = key_log.clone();
        }
        Ok(config)
    }
}

#[cfg(feature = "client")]
impl ClientTlsConfig {
    fn webpki_roots(&self) -> bool {
        #[cfg(feature = "tls-webpki-roots")]
        {
            self.webpki_roots
        }
        #[cfg(not(feature = "tls-webpki-roots"))]
        {
            false
        }
    }
}

/// A client's TLS, ready to dial.
#[cfg(feature = "client")]
#[derive(Clone)]
pub(crate) struct ClientTls {
    source: Source<ClientConfig>,
    server_name: ServerName<'static>,
    checks_host_names: bool,
    assume_http2: bool,
}

#[cfg(feature = "client")]
impl fmt::Debug for ClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientTls")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

#[cfg(all(feature = "client", feature = "http3"))]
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

#[cfg(feature = "client")]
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

#[cfg(feature = "server")]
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

#[cfg(feature = "client")]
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

/// A TLS session as channelz reports it: the cipher suite and the peer's
/// leaf certificate.
fn security_of(session: &rustls::CommonState) -> crate::channelz::Security {
    let cipher_suite = session
        .negotiated_cipher_suite()
        .map(|suite| {
            let suite = suite.suite();
            suite
                .as_str()
                .map_or_else(|| format!("{suite:?}"), str::to_owned)
        })
        .unwrap_or_default();
    let remote = session
        .peer_certificates()
        .and_then(|chain| chain.first())
        .map(|cert| cert.as_ref().to_vec());
    crate::channelz::Security::tls(cipher_suite, None, remote)
}

/// The operating system's CA certificates, loaded on first use and kept
/// for the life of the process.
#[cfg(feature = "client")]
fn native_roots() -> Result<&'static [CertificateDer<'static>], Error> {
    static ROOTS: std::sync::OnceLock<Result<Vec<CertificateDer<'static>>, String>> =
        std::sync::OnceLock::new();
    let loaded = ROOTS.get_or_init(|| {
        // The host's configuration, read from the real disk.
        let found = crate::rt::on_the_real_disk(rustls_native_certs::load_native_certs);
        if found.certs.is_empty() {
            let why = found
                .errors
                .first()
                .map_or_else(|| "it is empty".to_owned(), ToString::to_string);
            return Err(format!("cannot load the OS trust store: {why}"));
        }
        Ok(found.certs)
    });
    loaded.as_deref().map_err(tls_error)
}

#[cfg(test)]
mod alpn_tests {
    use super::alpn_with;

    #[test]
    fn ours_first_then_the_configs_others() {
        let theirs = vec![b"http/1.1".to_vec(), b"h2".to_vec(), b"x".to_vec()];
        assert_eq!(
            alpn_with(b"h2", &theirs),
            [b"h2".to_vec(), b"http/1.1".to_vec(), b"x".to_vec()]
        );
        // For QUIC: h3 first, and h2 (which QUIC can't carry) dropped.
        assert_eq!(
            alpn_with(b"h3", &[b"h2".to_vec(), b"h3".to_vec()]),
            [b"h3".to_vec()]
        );
        assert_eq!(alpn_with(b"h2", &[]), [b"h2".to_vec()]);
    }
}

#[cfg(all(test, feature = "client"))]
mod sni_tests {
    use super::*;

    fn enable_sni(config: ClientTlsConfig) -> bool {
        config
            .build("localhost")
            .unwrap()
            .source
            .current()
            .enable_sni
    }

    #[test]
    fn sni_is_sent_unless_turned_off() {
        let rcgen::CertifiedKey { cert, .. } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let built = || ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.pem()));
        assert!(enable_sni(built()));
        assert!(!enable_sni(built().send_sni(false)));
        assert!(enable_sni(built().send_sni(false).send_sni(true)));
        // A rustls config of one's own keeps its setting unless told.
        let rustls = built().build("localhost").unwrap().source.current();
        assert!(enable_sni(ClientTlsConfig::from_rustls(rustls.clone())));
        assert!(!enable_sni(
            ClientTlsConfig::from_rustls(rustls).send_sni(false)
        ));
    }

    /// A reload (new provider material) builds the config again: SNI stays
    /// off.
    #[test]
    fn sni_stays_off_after_a_reload() {
        let ca = |name: &str| {
            let rcgen::CertifiedKey { cert, .. } =
                rcgen::generate_simple_self_signed(vec![name.into()]).unwrap();
            Certificate::from_pem(cert.pem())
        };
        let store =
            Arc::new(CertificateStore::new(KeyMaterial::new().with_roots(ca("a"))).unwrap());
        let tls = ClientTlsConfig::new()
            .certificate_provider(store.clone())
            .send_sni(false)
            .build("localhost")
            .unwrap();
        let before = tls.source.current();
        assert!(!before.enable_sni);
        store
            .update(KeyMaterial::new().with_roots(ca("b")))
            .unwrap();
        let after = tls.source.current();
        assert!(!Arc::ptr_eq(&before, &after), "rebuilt");
        assert!(!after.enable_sni);
    }
}

#[cfg(all(test, feature = "client", feature = "server"))]
mod provider_tests {
    use rustls::NamedGroup;
    use rustls::{ClientConnection, ServerConnection};

    use super::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

    /// Two grpc-compio peers' key exchange group, from a handshake in
    /// memory.
    fn negotiated_group() -> NamedGroup {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let server = ServerTlsConfig::new()
            .identity(Identity::from_pem(cert.pem(), signing_key.serialize_pem()))
            .build()
            .unwrap();
        let client = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(cert.pem()))
            .build("localhost")
            .unwrap();
        let mut server = ServerConnection::new(server.source.current()).unwrap();
        let mut client =
            ClientConnection::new(client.source.current(), client.server_name.clone()).unwrap();
        while client.is_handshaking() || server.is_handshaking() {
            let mut bytes = Vec::new();
            client.write_tls(&mut bytes).unwrap();
            server.read_tls(&mut bytes.as_slice()).unwrap();
            server.process_new_packets().unwrap();
            bytes.clear();
            server.write_tls(&mut bytes).unwrap();
            client.read_tls(&mut bytes.as_slice()).unwrap();
            client.process_new_packets().unwrap();
        }
        let group = client.negotiated_key_exchange_group().unwrap().name();
        assert_eq!(
            server.negotiated_key_exchange_group().unwrap().name(),
            group
        );
        group
    }

    #[test]
    #[cfg(feature = "tls-aws-lc")]
    fn aws_lc_negotiates_post_quantum_hybrid() {
        assert_eq!(negotiated_group(), NamedGroup::X25519MLKEM768);
    }

    #[test]
    #[cfg(not(feature = "tls-aws-lc"))]
    fn ring_has_no_post_quantum_group() {
        assert_ne!(negotiated_group(), NamedGroup::X25519MLKEM768);
    }
}
