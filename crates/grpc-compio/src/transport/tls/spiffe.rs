//! SPIFFE trust bundle maps (gRFC A87): the map, and the verifiers that
//! pick a trust domain's roots by the peer's SPIFFE ID.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use base64::Engine;
use rustls::client::danger::HandshakeSignatureValid;
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, UnixTime};
use rustls::{
    CertificateError, DigitallySignedStruct, Error as TlsError, OtherError, RootCertStore,
    SignatureScheme,
};
use serde_json::Value;
use x509_parser::prelude::{FromDer, GeneralName, X509Certificate};

use super::crl::Crl;
use super::{Error, tls_error};

/// A SPIFFE trust bundle map (gRFC A87): for each trust domain, the CA
/// certificates that X.509 SVIDs of that domain chain to.
///
/// With a bundle map, a TLS config verifies the peer by its SPIFFE ID: the
/// peer's leaf certificate must carry exactly one URI SAN, a `spiffe://`
/// ID, and its chain is verified against the bundle of that ID's trust
/// domain only. A peer of a domain the map doesn't have is refused. The map
/// replaces the config's other roots.
///
/// The JSON is the SPIFFE bundle format, a JWK set per trust domain:
///
/// ```json
/// {"trust_domains": {"example.com": {"keys": [
///     {"kty": "EC", "use": "x509-svid", "x5c": ["<base64 DER>"]}
/// ]}}}
/// ```
///
/// Only `"use": "x509-svid"` keys are read, each with exactly one
/// certificate in `x5c`; other keys (`jwt-svid`) are skipped.
#[derive(Clone, PartialEq, Eq)]
pub struct SpiffeBundleMap {
    domains: BTreeMap<String, Vec<CertificateDer<'static>>>,
}

impl fmt::Debug for SpiffeBundleMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpiffeBundleMap")
            .field("trust_domains", &self.domains.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl SpiffeBundleMap {
    /// A map from its JSON.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when the JSON isn't a bundle map: no
    /// `trust_domains` object, a trust domain name that isn't valid, an
    /// `x509-svid` key without exactly one certificate, or a certificate
    /// that doesn't parse.
    pub fn from_json(json: impl AsRef<[u8]>) -> Result<Self, Error> {
        let bad = |message: String| tls_error(format!("SPIFFE bundle map: {message}"));
        let root: Value =
            serde_json::from_slice(json.as_ref()).map_err(|e| bad(format!("invalid JSON: {e}")))?;
        let domains = root
            .get("trust_domains")
            .and_then(Value::as_object)
            .ok_or_else(|| bad("no \"trust_domains\" object".into()))?;
        let mut map = BTreeMap::new();
        for (domain, bundle) in domains {
            if !valid_trust_domain(domain) {
                return Err(bad(format!("invalid trust domain {domain:?}")));
            }
            let keys = bundle
                .get("keys")
                .and_then(Value::as_array)
                .ok_or_else(|| bad(format!("{domain}: no \"keys\" array")))?;
            let mut certs = Vec::new();
            for key in keys {
                let usage = key
                    .get("use")
                    .and_then(Value::as_str)
                    .ok_or_else(|| bad(format!("{domain}: a key has no \"use\"")))?;
                if usage != "x509-svid" {
                    continue;
                }
                let x5c = key.get("x5c").and_then(Value::as_array);
                let [cert] = x5c.map(Vec::as_slice).unwrap_or_default() else {
                    return Err(bad(format!(
                        "{domain}: an x509-svid key needs exactly one certificate in \"x5c\""
                    )));
                };
                let der = cert
                    .as_str()
                    .and_then(|b64| base64::engine::general_purpose::STANDARD.decode(b64).ok())
                    .ok_or_else(|| bad(format!("{domain}: \"x5c\" isn't base64")))?;
                if X509Certificate::from_der(&der).is_err() {
                    return Err(bad(format!("{domain}: a certificate doesn't parse")));
                }
                certs.push(CertificateDer::from(der));
            }
            map.insert(domain.clone(), certs);
        }
        Ok(SpiffeBundleMap { domains: map })
    }

    /// The map in a JSON file.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] when the file can't be read, or as
    /// [`from_json`](Self::from_json).
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = path.as_ref();
        let json = crate::rt::on_the_real_disk(|| std::fs::read(path))
            .map_err(|e| tls_error(format!("read {}: {e}", path.display())))?;
        Self::from_json(json).map_err(|e| tls_error(format!("{}: {e}", path.display())))
    }

    /// The trust domains, in order.
    pub fn trust_domains(&self) -> impl Iterator<Item = &str> {
        self.domains.keys().map(String::as_str)
    }

    /// Each trust domain with roots, and its roots.
    fn stores(&self) -> impl Iterator<Item = (&String, Arc<RootCertStore>)> {
        self.domains.iter().filter_map(|(domain, certs)| {
            let mut store = RootCertStore::empty();
            let _ = store.add_parsable_certificates(certs.iter().cloned());
            (!store.is_empty()).then(|| (domain, Arc::new(store)))
        })
    }
}

/// A SPIFFE trust domain name: lowercase letters, digits, `.`, `-`, `_`.
fn valid_trust_domain(domain: &str) -> bool {
    !domain.is_empty()
        && domain
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b".-_".contains(&b))
}

/// Why a SPIFFE check refused a certificate.
#[derive(Debug)]
struct SpiffeError(String);

impl fmt::Display for SpiffeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SpiffeError {}

fn refused(message: impl Into<String>) -> TlsError {
    TlsError::InvalidCertificate(CertificateError::Other(OtherError(Arc::new(SpiffeError(
        message.into(),
    )))))
}

/// The trust domain of the leaf's SPIFFE ID: its one URI SAN, which must
/// be a `spiffe://` ID.
fn trust_domain(leaf: &CertificateDer<'_>) -> Result<String, TlsError> {
    let (_, cert) = X509Certificate::from_der(leaf.as_ref())
        .map_err(|_| TlsError::InvalidCertificate(CertificateError::BadEncoding))?;
    let uris: Vec<&str> = match cert.subject_alternative_name() {
        Ok(Some(san)) => san
            .value
            .general_names
            .iter()
            .filter_map(|name| match name {
                GeneralName::URI(uri) => Some(*uri),
                _ => None,
            })
            .collect(),
        Ok(None) => Vec::new(),
        Err(_) => return Err(TlsError::InvalidCertificate(CertificateError::BadEncoding)),
    };
    let [uri] = uris.as_slice() else {
        return Err(refused(format!(
            "SPIFFE: the certificate has {} URI SANs; it needs exactly one SPIFFE ID",
            uris.len()
        )));
    };
    let rest = uri
        .get(..9)
        .filter(|scheme| scheme.eq_ignore_ascii_case("spiffe://"))
        .map(|_| &uri[9..])
        .ok_or_else(|| refused(format!("SPIFFE: {uri:?} isn't a SPIFFE ID")))?;
    let domain = rest.split('/').next().unwrap_or_default();
    if !valid_trust_domain(domain) {
        return Err(refused(format!(
            "SPIFFE: {uri:?} has an invalid trust domain"
        )));
    }
    Ok(domain.to_owned())
}

/// The bundle map's verifier for `domain`.
fn for_domain<'a, V: ?Sized>(
    verifiers: &'a BTreeMap<String, Arc<V>>,
    domain: &str,
) -> Result<&'a Arc<V>, TlsError> {
    verifiers.get(domain).ok_or_else(|| {
        refused(format!(
            "SPIFFE: no trust bundle for the trust domain {domain:?}"
        ))
    })
}

#[cfg(feature = "client")]
pub(crate) use client::SpiffeServerVerifier;
#[cfg(feature = "server")]
pub(crate) use server::SpiffeClientVerifier;

#[cfg(feature = "client")]
mod client {
    use rustls::client::WebPkiServerVerifier;
    use rustls::client::danger::{ServerCertVerified, ServerCertVerifier};
    use rustls::pki_types::ServerName;

    use super::*;

    /// Verifies a server's certificate against its trust domain's bundle,
    /// and its name as the webpki verifier does.
    pub(crate) struct SpiffeServerVerifier {
        by_domain: BTreeMap<String, Arc<WebPkiServerVerifier>>,
        provider: Arc<CryptoProvider>,
    }

    impl fmt::Debug for SpiffeServerVerifier {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("SpiffeServerVerifier")
                .finish_non_exhaustive()
        }
    }

    impl SpiffeServerVerifier {
        pub(crate) fn new(
            map: &SpiffeBundleMap,
            crls: &[Crl],
            provider: Arc<CryptoProvider>,
        ) -> Result<Self, Error> {
            let mut by_domain = BTreeMap::new();
            for (domain, roots) in map.stores() {
                let verifier = super::super::server_verifier(roots, crls, provider.clone())?;
                by_domain.insert(domain.clone(), verifier);
            }
            Ok(SpiffeServerVerifier {
                by_domain,
                provider,
            })
        }
    }

    impl ServerCertVerifier for SpiffeServerVerifier {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            intermediates: &[CertificateDer<'_>],
            server_name: &ServerName<'_>,
            ocsp_response: &[u8],
            now: UnixTime,
        ) -> Result<ServerCertVerified, TlsError> {
            let domain = trust_domain(end_entity)?;
            for_domain(&self.by_domain, &domain)?.verify_server_cert(
                end_entity,
                intermediates,
                server_name,
                ocsp_response,
                now,
            )
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, TlsError> {
            verify_tls12_signature(
                message,
                cert,
                dss,
                &self.provider.signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, TlsError> {
            verify_tls13_signature(
                message,
                cert,
                dss,
                &self.provider.signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.provider
                .signature_verification_algorithms
                .supported_schemes()
        }
    }
}

#[cfg(feature = "server")]
mod server {
    use rustls::DistinguishedName;
    use rustls::server::WebPkiClientVerifier;
    use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};

    use super::*;

    /// Verifies a client's certificate against its trust domain's bundle.
    pub(crate) struct SpiffeClientVerifier {
        by_domain: BTreeMap<String, Arc<dyn ClientCertVerifier>>,
        optional: bool,
        provider: Arc<CryptoProvider>,
    }

    impl fmt::Debug for SpiffeClientVerifier {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("SpiffeClientVerifier")
                .field("optional", &self.optional)
                .finish_non_exhaustive()
        }
    }

    impl SpiffeClientVerifier {
        pub(crate) fn new(
            map: &SpiffeBundleMap,
            crls: &[Crl],
            optional: bool,
            provider: Arc<CryptoProvider>,
        ) -> Result<Self, Error> {
            let mut by_domain = BTreeMap::new();
            for (domain, roots) in map.stores() {
                let verifier = WebPkiClientVerifier::builder_with_provider(roots, provider.clone())
                    .with_crls(crls.iter().map(|crl| crl.der().clone()))
                    .allow_unknown_revocation_status()
                    .build()
                    .map_err(tls_error)?;
                by_domain.insert(domain.clone(), verifier);
            }
            Ok(SpiffeClientVerifier {
                by_domain,
                optional,
                provider,
            })
        }
    }

    impl ClientCertVerifier for SpiffeClientVerifier {
        fn root_hint_subjects(&self) -> &[DistinguishedName] {
            // The bundles' CAs may be many: no hints, the client sends its
            // SVID.
            &[]
        }

        fn client_auth_mandatory(&self) -> bool {
            !self.optional
        }

        fn verify_client_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            intermediates: &[CertificateDer<'_>],
            now: UnixTime,
        ) -> Result<ClientCertVerified, TlsError> {
            let domain = trust_domain(end_entity)?;
            for_domain(&self.by_domain, &domain)?.verify_client_cert(end_entity, intermediates, now)
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, TlsError> {
            verify_tls12_signature(
                message,
                cert,
                dss,
                &self.provider.signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, TlsError> {
            verify_tls13_signature(
                message,
                cert,
                dss,
                &self.provider.signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.provider
                .signature_verification_algorithms
                .supported_schemes()
        }
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod verifier_tests;
