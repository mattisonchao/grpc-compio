//! A self-signed certificate for `localhost` and `127.0.0.1`, and the TLS
//! configurations that use it. Made inside the simulation, so its
//! randomness comes from the seed and a run replays.

use grpc_compio::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// A certificate and its key, in PEM.
pub(crate) struct Pki {
    cert: String,
    key: String,
}

impl Pki {
    /// A new self-signed certificate.
    pub(crate) fn new() -> Pki {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
                .unwrap();
        Pki {
            cert: cert.pem(),
            key: signing_key.serialize_pem(),
        }
    }

    /// A server with this certificate.
    pub(crate) fn server(&self) -> ServerTlsConfig {
        ServerTlsConfig::new().identity(Identity::from_pem(&self.cert, &self.key))
    }

    /// The certificate chain, for a rustls configuration of one's own.
    pub(crate) fn chain(&self) -> Vec<CertificateDer<'static>> {
        vec![CertificateDer::from_pem_slice(self.cert.as_bytes()).unwrap()]
    }

    /// The private key, for a rustls configuration of one's own.
    pub(crate) fn key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::from_pem_slice(self.key.as_bytes()).unwrap()
    }

    /// A client that trusts this certificate.
    pub(crate) fn client(&self) -> ClientTlsConfig {
        ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&self.cert))
    }
}
