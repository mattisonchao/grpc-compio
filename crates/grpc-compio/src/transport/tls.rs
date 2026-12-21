//! TLS on rustls (ring provider), for the server and the client.
//!
//! rustls works on bytes only, so TLS runs over
//! [`rt::TcpStream`](crate::rt::TcpStream) through tokio-rustls, the same on
//! compio and on compio-sim.

use std::fmt;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
#[cfg(feature = "server")]
use std::time::Duration;

use rustls::RootCertStore;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::Error;

#[cfg(feature = "client")]
mod client;
mod crl;
#[cfg(feature = "client")]
mod dial;
mod key_log;
mod reload;
#[cfg(feature = "client")]
mod roots;
#[cfg(feature = "server")]
mod server;
mod spiffe;
pub(crate) mod telemetry;
#[cfg(feature = "client")]
mod verify;

#[cfg(feature = "client")]
pub use client::ClientTlsConfig;
pub use crl::{
    Crl, CrlProvider, DirectoryCrlProvider, DirectoryCrlProviderBuilder, StaticCrlProvider,
};
#[cfg(feature = "client")]
pub(crate) use dial::ClientTls;
#[cfg(feature = "client")]
pub use dial::TransportSecurity;
use key_log::KeyLogTo;
use reload::Reloading;
pub use reload::{
    CertificateProvider, CertificateStore, KeyMaterial, PemFileWatcher, PemFileWatcherBuilder,
};
#[cfg(feature = "client")]
use roots::native_roots;
#[cfg(feature = "server")]
pub(crate) use server::ServerTls;
#[cfg(feature = "server")]
pub use server::{ServerTlsConfig, ServerTransportSecurity};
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

#[cfg(test)]
mod alpn_tests;

#[cfg(all(test, feature = "client"))]
mod sni_tests;

#[cfg(all(test, feature = "client", feature = "server"))]
mod provider_tests;

#[cfg(all(test, feature = "client", feature = "server"))]
mod tls_tests;
