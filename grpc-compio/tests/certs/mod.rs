//! A self-signed certificate for `localhost` and `127.0.0.1`, made at test
//! time, and TLS configurations that use it.

#![allow(dead_code)]

use std::sync::Arc;

use rustls::pki_types::pem::PemObject;

use grpc_compio::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

/// A certificate and its key, in PEM.
pub struct Pki {
    pub cert: String,
    pub key: String,
}

impl Pki {
    /// A new self-signed certificate.
    pub fn new() -> Pki {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
                .unwrap();
        Pki {
            cert: cert.pem(),
            key: signing_key.serialize_pem(),
        }
    }

    /// A server with this certificate.
    pub fn server(&self) -> ServerTlsConfig {
        ServerTlsConfig::new().identity(Identity::from_pem(&self.cert, &self.key))
    }

    /// A client that trusts this certificate.
    pub fn client(&self) -> ClientTlsConfig {
        ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&self.cert))
    }

    /// A raw rustls server with this certificate (TLS 1.3, ALPN `h3`).
    pub fn rustls_server(&self) -> rustls::ServerConfig {
        let cert = self.der();
        let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(self.key.as_bytes()).unwrap();
        let mut config = rustls::ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        config.alpn_protocols = vec![b"h3".to_vec()];
        config
    }

    /// A raw rustls client that trusts this certificate (TLS 1.3, ALPN
    /// `h3`).
    pub fn rustls_client(&self) -> rustls::ClientConfig {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.der()).unwrap();
        let mut config = rustls::ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"h3".to_vec()];
        config
    }

    fn der(&self) -> rustls::pki_types::CertificateDer<'static> {
        rustls::pki_types::CertificateDer::from_pem_slice(self.cert.as_bytes()).unwrap()
    }
}

/// rustls 0.23.48 deprecated ring's provider for lacking post-quantum key
/// exchange; it is what the crate builds with.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}
