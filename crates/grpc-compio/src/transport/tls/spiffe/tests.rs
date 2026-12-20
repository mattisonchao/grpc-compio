//! Bundle map parsing and the SPIFFE ID check, without the network.

use super::*;

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, SanType};

fn ca(name: &str) -> CertifiedIssuer<'static, KeyPair> {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.distinguished_name.push(DnType::CommonName, name);
    let key = KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    CertifiedIssuer::self_signed(params, key).unwrap()
}

/// A leaf of `ca` with `uris` as its URI SANs.
fn leaf(ca: &CertifiedIssuer<'static, KeyPair>, uris: &[&str]) -> CertificateDer<'static> {
    let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    params.subject_alt_names.extend(
        uris.iter()
            .map(|uri| SanType::URI((*uri).try_into().unwrap())),
    );
    let key = KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    params.signed_by(&key, ca).unwrap().der().clone()
}

fn b64(der: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(der)
}

#[test]
fn a_bundle_map_parses() {
    let ca = ca("bundle CA");
    let json = format!(
        r#"{{"trust_domains": {{
            "example.com": {{"spiffe_sequence": 1, "keys": [
                {{"kty": "EC", "use": "x509-svid", "x5c": ["{}"]}},
                {{"kty": "EC", "use": "jwt-svid", "kid": "k"}}
            ]}},
            "empty.org": {{"keys": []}}
        }}}}"#,
        b64(ca.der())
    );
    let map = SpiffeBundleMap::from_json(&json).unwrap();
    assert_eq!(
        map.trust_domains().collect::<Vec<_>>(),
        ["empty.org", "example.com"]
    );
    assert_eq!(map.domains["example.com"].len(), 1);
    // Only domains with roots get a store.
    assert_eq!(map.stores().count(), 1);
    assert!(format!("{map:?}").contains("example.com"));
}

#[test]
fn bad_bundle_maps_are_refused() {
    let ca = ca("bad CA");
    let cert = b64(ca.der());
    for (json, want) in [
        ("not json".to_owned(), "invalid JSON"),
        ("{}".to_owned(), "no \"trust_domains\""),
        (
            r#"{"trust_domains": {"Upper.com": {"keys": []}}}"#.to_owned(),
            "invalid trust domain",
        ),
        (
            r#"{"trust_domains": {"": {"keys": []}}}"#.to_owned(),
            "invalid trust domain",
        ),
        (
            r#"{"trust_domains": {"a.com": {}}}"#.to_owned(),
            "no \"keys\"",
        ),
        (
            r#"{"trust_domains": {"a.com": {"keys": [{}]}}}"#.to_owned(),
            "no \"use\"",
        ),
        (
            r#"{"trust_domains": {"a.com": {"keys": [{"use": "x509-svid"}]}}}"#.to_owned(),
            "exactly one certificate",
        ),
        (
            format!(
                r#"{{"trust_domains": {{"a.com": {{"keys": [{{"use": "x509-svid", "x5c": ["{cert}", "{cert}"]}}]}}}}}}"#
            ),
            "exactly one certificate",
        ),
        (
            r#"{"trust_domains": {"a.com": {"keys": [{"use": "x509-svid", "x5c": ["!!"]}]}}}"#
                .to_owned(),
            "isn't base64",
        ),
        (
            r#"{"trust_domains": {"a.com": {"keys": [{"use": "x509-svid", "x5c": ["AAAA"]}]}}}"#
                .to_owned(),
            "doesn't parse",
        ),
    ] {
        let err = SpiffeBundleMap::from_json(&json).unwrap_err();
        assert!(err.to_string().contains(want), "{json}: {err}");
    }
}

#[test]
fn a_bundle_map_reads_from_a_file() {
    let path = std::env::temp_dir().join(format!("grpc-compio-spiffe-{}.json", std::process::id()));
    std::fs::write(&path, r#"{"trust_domains": {"a.com": {"keys": []}}}"#).unwrap();
    let map = SpiffeBundleMap::from_file(&path).unwrap();
    assert_eq!(map.trust_domains().collect::<Vec<_>>(), ["a.com"]);
    std::fs::write(&path, "{}").unwrap();
    let err = SpiffeBundleMap::from_file(&path).unwrap_err();
    assert!(err.to_string().contains("grpc-compio-spiffe"), "{err}");
    std::fs::remove_file(&path).unwrap();
    let err = SpiffeBundleMap::from_file(&path).unwrap_err();
    assert!(err.to_string().contains("read"), "{err}");
}

#[test]
fn the_trust_domain_comes_from_the_one_spiffe_id() {
    let ca = ca("id CA");
    let td = |uris: &[&str]| trust_domain(&leaf(&ca, uris)).map_err(|e| e.to_string());
    assert_eq!(
        td(&["spiffe://example.com/workload"]).unwrap(),
        "example.com"
    );
    assert_eq!(td(&["SPIFFE://example.com"]).unwrap(), "example.com");
    assert!(td(&[]).unwrap_err().contains("0 URI SANs"));
    assert!(
        td(&["spiffe://a.com/x", "spiffe://b.com/y"])
            .unwrap_err()
            .contains("2 URI SANs")
    );
    assert!(
        td(&["https://example.com"])
            .unwrap_err()
            .contains("isn't a SPIFFE ID")
    );
    assert!(td(&["spif"]).unwrap_err().contains("isn't a SPIFFE ID"));
    assert!(
        td(&["spiffe://Example.com/x"])
            .unwrap_err()
            .contains("invalid trust domain")
    );
    assert!(
        td(&["spiffe:///x"])
            .unwrap_err()
            .contains("invalid trust domain")
    );
    // Not a certificate at all.
    let junk = CertificateDer::from(vec![1, 2, 3]);
    assert_eq!(
        trust_domain(&junk).unwrap_err(),
        TlsError::InvalidCertificate(CertificateError::BadEncoding)
    );
}

#[test]
fn an_unknown_trust_domain_is_refused() {
    let verifiers: BTreeMap<String, Arc<()>> = [("a.com".to_owned(), Arc::new(()))].into();
    assert!(for_domain(&verifiers, "a.com").is_ok());
    let err = for_domain(&verifiers, "b.com").unwrap_err().to_string();
    assert!(
        err.contains("no trust bundle for the trust domain"),
        "{err}"
    );
    assert!(err.contains("b.com"), "{err}");
}
