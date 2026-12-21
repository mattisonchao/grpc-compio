//! The SPIFFE ID check on certificates whose SAN extension is missing or
//! unreadable, and how the verifiers and their refusals print.

use super::*;

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, CustomExtension, DnType, IsCa, KeyPair,
    SanType,
};

fn ca() -> CertifiedIssuer<'static, KeyPair> {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "verifier CA");
    let key = KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    CertifiedIssuer::self_signed(params, key).unwrap()
}

/// A leaf of `ca` made from `params`.
fn signed(
    params: CertificateParams,
    ca: &CertifiedIssuer<'static, KeyPair>,
) -> CertificateDer<'static> {
    let key = KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    params.signed_by(&key, ca).unwrap().der().clone()
}

/// A bundle map with `ca` as the roots of `a.example`.
fn map(ca: &CertifiedIssuer<'static, KeyPair>) -> SpiffeBundleMap {
    SpiffeBundleMap {
        domains: [("a.example".to_owned(), vec![ca.der().clone()])].into(),
    }
}

/// A certificate with no SAN extension at all has no SPIFFE ID.
#[test]
fn a_certificate_without_sans_has_no_spiffe_id() {
    let ca = ca();
    let leaf = signed(CertificateParams::new(Vec::<String>::new()).unwrap(), &ca);
    let err = trust_domain(&leaf).unwrap_err().to_string();
    assert!(err.contains("0 URI SANs"), "{err}");
}

/// Two SAN extensions make the SANs unreadable: a bad encoding, not a
/// SPIFFE ID.
#[test]
fn a_certificate_with_two_san_extensions_is_badly_encoded() {
    let ca = ca();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params
        .subject_alt_names
        .push(SanType::URI("spiffe://a.example/x".try_into().unwrap()));
    // A second SubjectAltName (2.5.29.17): SEQUENCE { [6] "spiffe://b/y" }.
    let uri = b"spiffe://b/y";
    let mut san = vec![0x30, uri.len() as u8 + 2, 0x86, uri.len() as u8];
    san.extend_from_slice(uri);
    params
        .custom_extensions
        .push(CustomExtension::from_oid_content(&[2, 5, 29, 17], san));
    let leaf = signed(params, &ca);
    assert_eq!(
        trust_domain(&leaf).unwrap_err(),
        TlsError::InvalidCertificate(CertificateError::BadEncoding)
    );
}

/// A refusal's error shows its message as it is.
#[test]
fn a_spiffe_refusal_displays_its_message() {
    let error = SpiffeError("SPIFFE: no trust bundle".to_owned());
    assert_eq!(error.to_string(), "SPIFFE: no trust bundle");
}

/// The server verifier prints its name only.
#[cfg(feature = "client")]
#[test]
fn the_server_verifier_prints_its_name() {
    let verifier = SpiffeServerVerifier::new(&map(&ca()), &[], super::super::provider()).unwrap();
    assert_eq!(format!("{verifier:?}"), "SpiffeServerVerifier { .. }");
}

/// The client verifier prints whether a client certificate is optional.
#[cfg(feature = "server")]
#[test]
fn the_client_verifier_prints_whether_certificates_are_optional() {
    for optional in [false, true] {
        let verifier =
            SpiffeClientVerifier::new(&map(&ca()), &[], optional, super::super::provider())
                .unwrap();
        assert_eq!(
            format!("{verifier:?}"),
            format!("SpiffeClientVerifier {{ optional: {optional}, .. }}")
        );
    }
}
