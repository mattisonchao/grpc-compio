//! Checking a server's certificate by its subject alternative names
//! instead of the host name: what xDS's SAN matchers (gRFC A29) need.

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, Error as TlsError, SignatureScheme};
use x509_parser::prelude::{FromDer, GeneralName, X509Certificate};

use crate::authz::StringMatch;

/// The subject alternative names of a server's certificate.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubjectAltNames {
    dns: Vec<String>,
    uris: Vec<String>,
    emails: Vec<String>,
    ips: Vec<IpAddr>,
}

impl SubjectAltNames {
    /// The DNS names, wildcards (`*.example.com`) as written.
    pub fn dns_names(&self) -> &[String] {
        &self.dns
    }

    /// The URIs, such as SPIFFE IDs.
    pub fn uris(&self) -> &[String] {
        &self.uris
    }

    /// The email addresses.
    pub fn emails(&self) -> &[String] {
        &self.emails
    }

    /// The IP addresses.
    pub fn ips(&self) -> &[IpAddr] {
        &self.ips
    }

    /// The names of the DER certificate `der`; `None` when it doesn't
    /// parse.
    pub(crate) fn of(der: &[u8]) -> Option<Self> {
        let (_, cert) = X509Certificate::from_der(der).ok()?;
        let mut names = SubjectAltNames::default();
        let Ok(Some(san)) = cert.subject_alternative_name() else {
            return Some(names);
        };
        for name in &san.value.general_names {
            match name {
                GeneralName::DNSName(dns) => names.dns.push((*dns).to_owned()),
                GeneralName::URI(uri) => names.uris.push((*uri).to_owned()),
                GeneralName::RFC822Name(email) => names.emails.push((*email).to_owned()),
                GeneralName::IPAddress(bytes) => match bytes.len() {
                    4 => names
                        .ips
                        .push(IpAddr::from(<[u8; 4]>::try_from(*bytes).ok()?)),
                    16 => names
                        .ips
                        .push(IpAddr::from(<[u8; 16]>::try_from(*bytes).ok()?)),
                    _ => {}
                },
                _ => {}
            }
        }
        Some(names)
    }
}

/// Decides whether a server's certificate names the server the client
/// meant, in place of the usual host name check. The chain is still
/// verified against the trusted CAs first.
///
/// Set one with
/// [`ClientTlsConfig::server_name_check`](super::ClientTlsConfig::server_name_check).
/// [`SanMatchers`] is the check xDS (gRFC A29) asks for.
pub trait ServerNameCheck: Send + Sync + 'static {
    /// Whether a certificate with these names is acceptable.
    fn check(&self, names: &SubjectAltNames) -> bool;
}

impl<F: Fn(&SubjectAltNames) -> bool + Send + Sync + 'static> ServerNameCheck for F {
    fn check(&self, names: &SubjectAltNames) -> bool {
        self(names)
    }
}

/// Accepts a certificate when any of its subject alternative names (DNS,
/// URI, email or IP) matches any of the matchers, as xDS's
/// `match_subject_alt_names` (gRFC A29). With no matchers, any certificate
/// the CAs vouch for is accepted.
///
/// An exact matcher also matches a wildcard DNS name (`*.example.com`)
/// standing for one label (`api.example.com`, not `a.b.example.com`).
#[derive(Debug, Clone, Default)]
pub struct SanMatchers(Vec<StringMatch>);

impl SanMatchers {
    /// Matchers, any of which may match.
    pub fn new(matchers: impl IntoIterator<Item = StringMatch>) -> Self {
        SanMatchers(matchers.into_iter().collect())
    }
}

/// Whether the wildcard DNS name `pattern` (`*.example.com`) stands for
/// `name`.
fn wildcard_matches(pattern: &str, name: &str, ignore_case: bool) -> bool {
    let Some(suffix) = pattern.strip_prefix('*') else {
        return false;
    };
    if !suffix.starts_with('.') || name.len() <= suffix.len() {
        return false;
    }
    let (label, rest) = name.split_at(name.len() - suffix.len());
    let same = if ignore_case {
        rest.eq_ignore_ascii_case(suffix)
    } else {
        rest == suffix
    };
    same && !label.contains('.')
}

impl ServerNameCheck for SanMatchers {
    fn check(&self, names: &SubjectAltNames) -> bool {
        if self.0.is_empty() {
            return true;
        }
        let ips: Vec<String> = names.ips.iter().map(IpAddr::to_string).collect();
        self.0.iter().any(|matcher| {
            let dns = names.dns.iter().any(|dns| {
                matcher.matches(dns)
                    || matcher
                        .exact_value()
                        .is_some_and(|(name, case)| wildcard_matches(dns, name, case))
            });
            dns || names
                .uris
                .iter()
                .chain(&names.emails)
                .chain(&ips)
                .any(|name| matcher.matches(name))
        })
    }
}

/// rustls's web PKI verification, with the host name check replaced.
pub(crate) struct NameCheckVerifier {
    inner: Arc<dyn ServerCertVerifier>,
    check: Arc<dyn ServerNameCheck>,
}

impl fmt::Debug for NameCheckVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NameCheckVerifier").finish_non_exhaustive()
    }
}

impl NameCheckVerifier {
    pub(crate) fn new(inner: Arc<dyn ServerCertVerifier>, check: Arc<dyn ServerNameCheck>) -> Self {
        NameCheckVerifier { inner, check }
    }
}

impl ServerCertVerifier for NameCheckVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        // The chain is checked before the name: a name error means the
        // chain is good.
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(_)
            | Err(TlsError::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => {}
            Err(error) => return Err(error),
        }
        let names = SubjectAltNames::of(end_entity)
            .ok_or(TlsError::InvalidCertificate(CertificateError::BadEncoding))?;
        if self.check.check(&names) {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(TlsError::InvalidCertificate(
                CertificateError::NotValidForName,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(dns: &[&str], uris: &[&str], emails: &[&str], ips: &[&str]) -> SubjectAltNames {
        SubjectAltNames {
            dns: dns.iter().map(|s| s.to_string()).collect(),
            uris: uris.iter().map(|s| s.to_string()).collect(),
            emails: emails.iter().map(|s| s.to_string()).collect(),
            ips: ips.iter().map(|s| s.parse().unwrap()).collect(),
        }
    }

    #[test]
    fn no_matchers_accept_anything() {
        assert!(SanMatchers::default().check(&SubjectAltNames::default()));
    }

    #[test]
    fn any_name_of_any_kind_may_match_any_matcher() {
        let matchers = SanMatchers::new([
            StringMatch::exact("spiffe://td/ns/a/sa/b"),
            StringMatch::suffix(".internal"),
            StringMatch::exact("10.0.0.1"),
            StringMatch::exact("ops@example.com"),
        ]);
        assert!(matchers.check(&names(&[], &["spiffe://td/ns/a/sa/b"], &[], &[])));
        assert!(matchers.check(&names(&["db.internal"], &[], &[], &[])));
        assert!(matchers.check(&names(&[], &[], &[], &["10.0.0.1"])));
        assert!(matchers.check(&names(&[], &[], &["ops@example.com"], &[])));
        assert!(!matchers.check(&names(
            &["db.external"],
            &["spiffe://td/ns/a/sa/c"],
            &["dev@example.com"],
            &["10.0.0.2"]
        )));
        assert!(!matchers.check(&SubjectAltNames::default()));
    }

    #[test]
    fn exact_matchers_match_wildcard_dns_names() {
        let exact = SanMatchers::new([StringMatch::exact("api.example.com")]);
        assert!(exact.check(&names(&["*.example.com"], &[], &[], &[])));
        assert!(!exact.check(&names(&["*.other.com"], &[], &[], &[])));
        let deep = SanMatchers::new([StringMatch::exact("a.b.example.com")]);
        assert!(!deep.check(&names(&["*.example.com"], &[], &[], &[])));
        let bare = SanMatchers::new([StringMatch::exact("example.com")]);
        assert!(!bare.check(&names(&["*.example.com"], &[], &[], &[])));
        let any_case = SanMatchers::new([StringMatch::exact("API.Example.com").ignore_case(true)]);
        assert!(any_case.check(&names(&["*.example.COM"], &[], &[], &[])));
        // Only exact matchers expand wildcards.
        let prefix = SanMatchers::new([StringMatch::prefix("api.")]);
        assert!(!prefix.check(&names(&["*.example.com"], &[], &[], &[])));
        // A star that isn't a whole first label is no wildcard.
        assert!(!wildcard_matches("*example.com", "api.example.com", false));
        assert!(!wildcard_matches("a*.example.com", "ab.example.com", false));
    }

    #[test]
    fn names_are_read_from_certificates() {
        let mut params = rcgen::CertificateParams::new(vec!["db.internal".to_owned()]).unwrap();
        params
            .subject_alt_names
            .push(rcgen::SanType::URI("spiffe://td/x".try_into().unwrap()));
        params.subject_alt_names.push(rcgen::SanType::Rfc822Name(
            "ops@example.com".try_into().unwrap(),
        ));
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress("10.0.0.1".parse().unwrap()));
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress("::1".parse().unwrap()));
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let der = params.self_signed(&key).unwrap().der().to_vec();
        assert_eq!(
            SubjectAltNames::of(&der).unwrap(),
            names(
                &["db.internal"],
                &["spiffe://td/x"],
                &["ops@example.com"],
                &["10.0.0.1", "::1"]
            )
        );
        assert_eq!(SubjectAltNames::of(b"junk"), None);
    }

    /// Each accessor gives its kind of name.
    #[test]
    fn accessors_give_each_kind() {
        let all = names(
            &["a.example"],
            &["spiffe://td/a"],
            &["a@example.com"],
            &["::1"],
        );
        assert_eq!(all.dns_names(), ["a.example"]);
        assert_eq!(all.uris(), ["spiffe://td/a"]);
        assert_eq!(all.emails(), ["a@example.com"]);
        assert_eq!(all.ips(), ["::1".parse::<IpAddr>().unwrap()]);
    }

    /// A certificate without the extension has no names.
    #[test]
    fn a_certificate_without_alternative_names_has_none() {
        let params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let der = params.self_signed(&key).unwrap().der().to_vec();
        assert_eq!(SubjectAltNames::of(&der), Some(SubjectAltNames::default()));
    }

    /// Names of other kinds (a registered ID), and IP addresses that are
    /// neither 4 nor 16 bytes, are skipped.
    #[test]
    fn other_names_and_odd_addresses_are_skipped() {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        // subjectAltName (2.5.29.17): a SEQUENCE of a 5-byte iPAddress [7],
        // a registeredID [8] (OID 1.2.3.4) and a dNSName [2].
        let san = [
            0x30, 0x10, // SEQUENCE
            0x87, 0x05, 1, 2, 3, 4, 5, // iPAddress, 5 bytes
            0x88, 0x03, 0x2a, 0x03, 0x04, // registeredID 1.2.3.4
            0x82, 0x02, b'a', b'b', // dNSName "ab"
        ];
        params
            .custom_extensions
            .push(rcgen::CustomExtension::from_oid_content(
                &[2, 5, 29, 17],
                san.to_vec(),
            ));
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let der = params.self_signed(&key).unwrap().der().to_vec();
        assert_eq!(
            SubjectAltNames::of(&der),
            Some(names(&["ab"], &[], &[], &[]))
        );
    }

    /// The verifier shows only its type.
    #[test]
    fn the_verifier_debug_names_the_type() {
        let mut roots = rustls::RootCertStore::empty();
        let params = rcgen::CertificateParams::new(vec!["ca.example".to_owned()]).unwrap();
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        roots
            .add(params.self_signed(&key).unwrap().der().clone())
            .unwrap();
        let webpki = rustls::client::WebPkiServerVerifier::builder_with_provider(
            Arc::new(roots),
            crate::transport::tls::provider(),
        )
        .build()
        .unwrap();
        let verifier = NameCheckVerifier::new(webpki, Arc::new(SanMatchers::default()));
        assert_eq!(format!("{verifier:?}"), "NameCheckVerifier { .. }");
    }
}
