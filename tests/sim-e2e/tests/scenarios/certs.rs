//! A self-signed certificate for `localhost` and `127.0.0.1`, and the TLS
//! configurations that use it. Made inside the simulation, so its
//! randomness comes from the seed and a run replays.

use grpc_compio::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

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

    /// A client that trusts this certificate.
    pub(crate) fn client(&self) -> ClientTlsConfig {
        ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&self.cert))
    }
}
