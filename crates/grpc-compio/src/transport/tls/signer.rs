//! Private key offload (gRFC A107): the TLS handshake's signature comes from
//! a [`PrivateKeySigner`] instead of a key in memory, e.g. from an HSM or a
//! remote key service.

use std::fmt;
use std::sync::Arc;

use rustls::SignatureScheme;
use rustls::sign::{Signer, SigningKey};

/// Signs the TLS handshake for an [`Identity`](super::Identity) whose
/// private key lives elsewhere (gRFC A107; gRPC C++'s
/// `grpc::experimental::PrivateKeySigner`).
///
/// Give one to [`Identity::from_signer`](super::Identity::from_signer), with
/// the certificate chain of the key it signs for. The identity then works
/// wherever a PEM identity does: [`ServerTlsConfig::identity`],
/// [`ClientTlsConfig::identity`] and [`KeyMaterial`](super::KeyMaterial).
///
/// **`sign` blocks the core.** rustls asks for the signature synchronously,
/// inside the handshake, so `sign` runs on the thread of the core that
/// owns the connection, and every call and connection on that core waits
/// until it returns. gRPC C++'s signer is asynchronous; rustls has no
/// asynchronous signing yet. Keep `sign` fast (a local HSM, a cached
/// session), or give the server enough cores that one slow handshake
/// doesn't stall the others.
///
/// [`ServerTlsConfig::identity`]: super::ServerTlsConfig::identity
/// [`ClientTlsConfig::identity`]: super::ClientTlsConfig::identity
pub trait PrivateKeySigner: Send + Sync + fmt::Debug + 'static {
    /// Signs `data` (the handshake transcript to sign, not a digest) with
    /// `algorithm`, one of [`algorithms`](PrivateKeySigner::algorithms).
    /// An error fails the handshake.
    fn sign(
        &self,
        data: &[u8],
        algorithm: SignatureAlgorithm,
    ) -> Result<Vec<u8>, PrivateKeySignerError>;

    /// The algorithms the key can sign with, the preferred first. The
    /// handshake uses the first one the peer offers. Must not be empty.
    fn algorithms(&self) -> &[SignatureAlgorithm];
}

/// A TLS signature algorithm a [`PrivateKeySigner`] signs with (gRPC C++'s
/// names; the TLS `SignatureScheme`s of RFC 8446).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SignatureAlgorithm {
    /// RSASSA-PKCS1-v1_5 with SHA-256 (`rsa_pkcs1_sha256`; TLS 1.2 only).
    RsaPkcs1Sha256,
    /// RSASSA-PKCS1-v1_5 with SHA-384 (`rsa_pkcs1_sha384`; TLS 1.2 only).
    RsaPkcs1Sha384,
    /// RSASSA-PKCS1-v1_5 with SHA-512 (`rsa_pkcs1_sha512`; TLS 1.2 only).
    RsaPkcs1Sha512,
    /// ECDSA on P-256 with SHA-256 (`ecdsa_secp256r1_sha256`).
    EcdsaSecp256r1Sha256,
    /// ECDSA on P-384 with SHA-384 (`ecdsa_secp384r1_sha384`).
    EcdsaSecp384r1Sha384,
    /// ECDSA on P-521 with SHA-512 (`ecdsa_secp521r1_sha512`).
    EcdsaSecp521r1Sha512,
    /// RSASSA-PSS (rsaEncryption key) with SHA-256 (`rsa_pss_rsae_sha256`).
    RsaPssRsaeSha256,
    /// RSASSA-PSS (rsaEncryption key) with SHA-384 (`rsa_pss_rsae_sha384`).
    RsaPssRsaeSha384,
    /// RSASSA-PSS (rsaEncryption key) with SHA-512 (`rsa_pss_rsae_sha512`).
    RsaPssRsaeSha512,
    /// Ed25519 (`ed25519`).
    Ed25519,
}

impl SignatureAlgorithm {
    fn scheme(self) -> SignatureScheme {
        use SignatureAlgorithm::*;
        match self {
            RsaPkcs1Sha256 => SignatureScheme::RSA_PKCS1_SHA256,
            RsaPkcs1Sha384 => SignatureScheme::RSA_PKCS1_SHA384,
            RsaPkcs1Sha512 => SignatureScheme::RSA_PKCS1_SHA512,
            EcdsaSecp256r1Sha256 => SignatureScheme::ECDSA_NISTP256_SHA256,
            EcdsaSecp384r1Sha384 => SignatureScheme::ECDSA_NISTP384_SHA384,
            EcdsaSecp521r1Sha512 => SignatureScheme::ECDSA_NISTP521_SHA512,
            RsaPssRsaeSha256 => SignatureScheme::RSA_PSS_SHA256,
            RsaPssRsaeSha384 => SignatureScheme::RSA_PSS_SHA384,
            RsaPssRsaeSha512 => SignatureScheme::RSA_PSS_SHA512,
            Ed25519 => SignatureScheme::ED25519,
        }
    }

    /// The key type, which TLS 1.2 matches against the cipher suite.
    fn key_type(self) -> rustls::SignatureAlgorithm {
        use SignatureAlgorithm::*;
        match self {
            RsaPkcs1Sha256 | RsaPkcs1Sha384 | RsaPkcs1Sha512 | RsaPssRsaeSha256
            | RsaPssRsaeSha384 | RsaPssRsaeSha512 => rustls::SignatureAlgorithm::RSA,
            EcdsaSecp256r1Sha256 | EcdsaSecp384r1Sha384 | EcdsaSecp521r1Sha512 => {
                rustls::SignatureAlgorithm::ECDSA
            }
            Ed25519 => rustls::SignatureAlgorithm::ED25519,
        }
    }
}

/// Why a [`PrivateKeySigner`] couldn't sign. The handshake fails with it.
#[non_exhaustive]
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PrivateKeySignerError {
    /// Signing failed; the message says why.
    #[error("private key signing failed: {0}")]
    Failed(String),
}

/// A [`PrivateKeySigner`] as rustls's signing key.
#[derive(Debug)]
pub(super) struct OffloadedKey {
    signer: Arc<dyn PrivateKeySigner>,
    key_type: rustls::SignatureAlgorithm,
}

impl OffloadedKey {
    /// The key, or `None` when the signer names no algorithm.
    pub(super) fn new(signer: Arc<dyn PrivateKeySigner>) -> Option<OffloadedKey> {
        let key_type = signer.algorithms().first()?.key_type();
        Some(OffloadedKey { signer, key_type })
    }
}

impl SigningKey for OffloadedKey {
    fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
        let algorithm = self
            .signer
            .algorithms()
            .iter()
            .copied()
            .find(|a| offered.contains(&a.scheme()))?;
        Some(Box::new(OffloadedSigner {
            signer: self.signer.clone(),
            algorithm,
        }))
    }

    fn algorithm(&self) -> rustls::SignatureAlgorithm {
        self.key_type
    }
}

/// One handshake's signature, with the algorithm chosen for it.
#[derive(Debug)]
struct OffloadedSigner {
    signer: Arc<dyn PrivateKeySigner>,
    algorithm: SignatureAlgorithm,
}

impl Signer for OffloadedSigner {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, rustls::Error> {
        self.signer
            .sign(message, self.algorithm)
            .map_err(|e| rustls::Error::General(e.to_string()))
    }

    fn scheme(&self) -> SignatureScheme {
        self.algorithm.scheme()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Fails(Vec<SignatureAlgorithm>);

    impl PrivateKeySigner for Fails {
        fn sign(&self, _: &[u8], _: SignatureAlgorithm) -> Result<Vec<u8>, PrivateKeySignerError> {
            Err(PrivateKeySignerError::Failed("no HSM".into()))
        }

        fn algorithms(&self) -> &[SignatureAlgorithm] {
            &self.0
        }
    }

    const ALL: [SignatureAlgorithm; 10] = [
        SignatureAlgorithm::RsaPkcs1Sha256,
        SignatureAlgorithm::RsaPkcs1Sha384,
        SignatureAlgorithm::RsaPkcs1Sha512,
        SignatureAlgorithm::EcdsaSecp256r1Sha256,
        SignatureAlgorithm::EcdsaSecp384r1Sha384,
        SignatureAlgorithm::EcdsaSecp521r1Sha512,
        SignatureAlgorithm::RsaPssRsaeSha256,
        SignatureAlgorithm::RsaPssRsaeSha384,
        SignatureAlgorithm::RsaPssRsaeSha512,
        SignatureAlgorithm::Ed25519,
    ];

    #[test]
    fn each_algorithm_maps_to_its_scheme_and_key_type() {
        let schemes: Vec<SignatureScheme> = ALL.iter().map(|a| a.scheme()).collect();
        assert_eq!(
            schemes,
            [
                SignatureScheme::RSA_PKCS1_SHA256,
                SignatureScheme::RSA_PKCS1_SHA384,
                SignatureScheme::RSA_PKCS1_SHA512,
                SignatureScheme::ECDSA_NISTP256_SHA256,
                SignatureScheme::ECDSA_NISTP384_SHA384,
                SignatureScheme::ECDSA_NISTP521_SHA512,
                SignatureScheme::RSA_PSS_SHA256,
                SignatureScheme::RSA_PSS_SHA384,
                SignatureScheme::RSA_PSS_SHA512,
                SignatureScheme::ED25519,
            ]
        );
        let types: Vec<rustls::SignatureAlgorithm> = ALL.iter().map(|a| a.key_type()).collect();
        use rustls::SignatureAlgorithm::{ECDSA, ED25519, RSA};
        assert_eq!(
            types,
            [RSA, RSA, RSA, ECDSA, ECDSA, ECDSA, RSA, RSA, RSA, ED25519]
        );
    }

    #[test]
    fn the_signers_first_offered_algorithm_is_chosen() {
        let key = OffloadedKey::new(Arc::new(Fails(vec![
            SignatureAlgorithm::RsaPssRsaeSha512,
            SignatureAlgorithm::RsaPssRsaeSha256,
        ])))
        .expect("a key");
        assert_eq!(key.algorithm(), rustls::SignatureAlgorithm::RSA);
        let signer = key
            .choose_scheme(&[
                SignatureScheme::RSA_PSS_SHA256,
                SignatureScheme::RSA_PSS_SHA512,
            ])
            .expect("a shared scheme");
        assert_eq!(signer.scheme(), SignatureScheme::RSA_PSS_SHA512);
        // The signer's error fails the handshake, with its message.
        let err = signer.sign(b"transcript").unwrap_err();
        assert_eq!(
            err,
            rustls::Error::General("private key signing failed: no HSM".into())
        );
        // Nothing in common: no signer.
        assert!(key.choose_scheme(&[SignatureScheme::ED25519]).is_none());
    }

    #[test]
    fn a_signer_without_algorithms_is_no_key() {
        assert!(OffloadedKey::new(Arc::new(Fails(Vec::new()))).is_none());
    }
}
