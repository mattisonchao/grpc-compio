// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// `TlsIo`, the ALPN checks and the TLS handshake with its timeout are adapted
// from Oxia crates/oxia-common/src/rpc/tcp.rs, connection.rs and
// grpc_server/listener.rs (at f07ffb00) for grpc-compio.

//! TLS on rustls (ring provider), for the server and the client.
//!
//! rustls only computes over bytes, so the TLS streams run over
//! [`rt::TcpStream`](crate::rt::TcpStream) through tokio-rustls, the same on
//! compio and under the deterministic runtime.

use std::fmt;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::Error;

/// The only application protocol gRPC speaks over TLS.
const ALPN_H2: &[u8] = b"h2";

/// What grpc-go reports when the peer didn't select HTTP/2 with ALPN.
pub(crate) const MISSING_ALPN: &str =
    "credentials: cannot check peer: missing selected ALPN property";

/// How long a client has to finish the TLS handshake. Default 10 s.
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The peer's certificate chain, leaf first, as the server got it in the TLS
/// handshake.
pub(crate) type PeerCerts = Arc<Vec<CertificateDer<'static>>>;

/// rustls's ring provider. rustls 0.23.48 deprecated it because ring has no
/// post-quantum key exchange. grpc-compio keeps it: it builds without the
/// CMake toolchain that aws-lc-rs needs.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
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
#[derive(Debug, Clone, Default)]
pub struct ServerTlsConfig {
    identity: Option<Identity>,
    client_ca_root: Option<Certificate>,
    client_auth_optional: bool,
    timeout: Option<Duration>,
}

impl ServerTlsConfig {
    /// Settings with no identity yet.
    pub fn new() -> Self {
        Self::default()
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

    /// How long a client has to finish the TLS handshake. Default 10 s.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub(crate) fn build(&self) -> Result<ServerTls, Error> {
        let identity = self
            .identity
            .as_ref()
            .ok_or_else(|| tls_error("a server needs an identity"))?;
        let (certs, key) = identity.parse()?;
        let provider = provider();
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?;
        let builder = match &self.client_ca_root {
            None => builder.with_no_client_auth(),
            Some(ca) => {
                let verifier =
                    WebPkiClientVerifier::builder_with_provider(Arc::new(ca.roots()?), provider);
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
        Ok(ServerTls {
            acceptor: tokio_rustls::TlsAcceptor::from(Arc::new(config)),
            timeout: self.timeout.unwrap_or(DEFAULT_HANDSHAKE_TIMEOUT),
        })
    }
}

/// A server's TLS, ready to accept.
#[derive(Clone)]
pub(crate) struct ServerTls {
    acceptor: tokio_rustls::TlsAcceptor,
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
    /// The rustls configuration, for QUIC, with ALPN `protocol` instead of
    /// `h2`.
    #[cfg(feature = "http3")]
    pub(crate) fn rustls_config(&self, protocol: &[u8]) -> ServerConfig {
        let mut config = ServerConfig::clone(self.acceptor.config());
        config.alpn_protocols = vec![protocol.to_vec()];
        config
    }

    pub(crate) fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Runs the server's side of the handshake on `io`. Refuses a client that
    /// didn't select HTTP/2 with ALPN, as grpc-go does.
    pub(crate) async fn accept<I>(
        &self,
        io: I,
    ) -> io::Result<(TlsIo<tokio_rustls::server::TlsStream<I>>, Option<PeerCerts>)>
    where
        I: AsyncRead + AsyncWrite + Unpin,
    {
        let stream = self.acceptor.accept(io).await?;
        let (_, connection) = stream.get_ref();
        if connection.alpn_protocol() != Some(ALPN_H2) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, MISSING_ALPN));
        }
        let certs = connection
            .peer_certificates()
            .map(|certs| Arc::new(certs.iter().map(|c| c.clone().into_owned()).collect()));
        Ok((TlsIo(stream), certs))
    }
}

/// A TLS stream with the peer's end of the connection as the end of reads.
///
/// A peer that closes without TLS's `close_notify` ends the reads, as Go's
/// TLS reports the end of the connection, rather than failing them.
#[derive(Debug)]
pub(crate) struct TlsIo<S>(S);

impl<S: AsyncRead + Unpin> AsyncRead for TlsIo<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match ready!(Pin::new(&mut self.0).poll_read(cx, buf)) {
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Poll::Ready(Ok(())),
            read => Poll::Ready(read),
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for TlsIo<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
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
#[derive(Debug, Clone, Default)]
pub struct ClientTlsConfig {
    domain_name: Option<String>,
    cas: Vec<Certificate>,
    identity: Option<Identity>,
}

impl ClientTlsConfig {
    /// Settings that trust no CA yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The name to verify the server's certificate against, and to send as
    /// SNI. Default: the endpoint's host.
    pub fn domain_name(mut self, domain_name: impl Into<String>) -> Self {
        self.domain_name = Some(domain_name.into());
        self
    }

    /// Trusts the CA certificates in `ca`. Call again to add more. At least
    /// one is required.
    pub fn ca_certificate(mut self, ca: Certificate) -> Self {
        self.cas.push(ca);
        self
    }

    /// The certificate and key the client presents, for mutual TLS.
    pub fn identity(mut self, identity: Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// The settings for dialing `host`.
    pub(crate) fn build(&self, host: &str) -> Result<ClientTls, Error> {
        let mut roots = RootCertStore::empty();
        for ca in &self.cas {
            roots.roots.extend(ca.roots()?.roots);
        }
        if roots.is_empty() {
            return Err(tls_error("a client needs a CA certificate"));
        }
        let name = self.domain_name.as_deref().unwrap_or(host);
        let name = name.trim_start_matches('[').trim_end_matches(']');
        let server_name = ServerName::try_from(name.to_owned())
            .map_err(|e| tls_error(format!("invalid server name {name:?}: {e}")))?;
        let builder = ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .with_root_certificates(roots);
        let mut config = match &self.identity {
            None => builder.with_no_client_auth(),
            Some(identity) => {
                let (certs, key) = identity.parse()?;
                builder
                    .with_client_auth_cert(certs, key)
                    .map_err(tls_error)?
            }
        };
        config.alpn_protocols = vec![ALPN_H2.to_vec()];
        Ok(ClientTls {
            connector: tokio_rustls::TlsConnector::from(Arc::new(config)),
            server_name,
        })
    }
}

/// A client's TLS, ready to dial.
#[derive(Clone)]
pub(crate) struct ClientTls {
    connector: tokio_rustls::TlsConnector,
    server_name: ServerName<'static>,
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
    /// The rustls configuration, for QUIC, with ALPN `protocol` instead of
    /// `h2`.
    pub(crate) fn rustls_config(&self, protocol: &[u8]) -> ClientConfig {
        let mut config = ClientConfig::clone(self.connector.config());
        config.alpn_protocols = vec![protocol.to_vec()];
        config
    }

    /// The name the server's certificate must have.
    pub(crate) fn server_name(&self) -> &ServerName<'static> {
        &self.server_name
    }
}

impl ClientTls {
    /// Runs the client's side of the handshake on `io`. Fails if the server
    /// didn't select HTTP/2 with ALPN, as grpc-go does.
    pub(crate) async fn connect<I>(
        &self,
        io: I,
    ) -> io::Result<TlsIo<tokio_rustls::client::TlsStream<I>>>
    where
        I: AsyncRead + AsyncWrite + Unpin,
    {
        let stream = self.connector.connect(self.server_name.clone(), io).await?;
        if stream.get_ref().1.alpn_protocol() != Some(ALPN_H2) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, MISSING_ALPN));
        }
        Ok(TlsIo(stream))
    }
}
