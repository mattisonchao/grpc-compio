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
