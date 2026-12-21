use super::*;
use rcgen::{CertificateParams, DnType, DnValue, KeyPair, SanType};

fn der(params: CertificateParams) -> Vec<u8> {
    let key = KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    params.self_signed(&key).unwrap().der().to_vec()
}

#[test]
fn uri_sans_then_dns_sans_then_the_subject() {
    let mut params = CertificateParams::new(vec!["db.example.com".to_owned()]).unwrap();
    params.subject_alt_names.push(SanType::URI(
        "spiffe://example.org/ns/a/sa/b".try_into().unwrap(),
    ));
    params
        .subject_alt_names
        .push(SanType::DnsName("web.example.com".try_into().unwrap()));
    params
        .subject_alt_names
        .push(SanType::IpAddress("10.0.0.1".parse().unwrap()));
    params.distinguished_name = rcgen::DistinguishedName::new();
    params.distinguished_name.push(DnType::CountryName, "US");
    params
        .distinguished_name
        .push(DnType::OrganizationName, "Example, Inc.");
    params.distinguished_name.push(DnType::CommonName, "web");
    assert_eq!(
        of(&der(params)).unwrap(),
        [
            "spiffe://example.org/ns/a/sa/b",
            "db.example.com",
            "web.example.com",
            "CN=web,O=Example\\, Inc.,C=US",
        ]
    );
}

#[test]
fn a_certificate_without_sans_has_its_subject() {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, "client");
    assert_eq!(of(&der(params)).unwrap(), ["CN=client"]);
}

#[test]
fn garbage_is_not_a_certificate() {
    assert_eq!(of(b"not a certificate"), None);
    assert_eq!(spiffe_id(b"not a certificate"), None);
}

fn with_uris(uris: &[&str]) -> Vec<u8> {
    let mut params = CertificateParams::new(vec!["db.example.com".to_owned()]).unwrap();
    for uri in uris {
        params
            .subject_alt_names
            .push(SanType::URI((*uri).try_into().unwrap()));
    }
    der(params)
}

/// gRPC C++'s `x509_spiffe_id`: exactly one URI SAN, a valid SPIFFE ID.
#[test]
fn the_spiffe_id_is_the_only_uri_san() {
    let id = "spiffe://example.org/ns/a/sa/b";
    assert_eq!(spiffe_id(&with_uris(&[id])).as_deref(), Some(id));
    // DNS SANs alone, two URIs, or a URI that isn't a SPIFFE ID: none.
    assert_eq!(spiffe_id(&with_uris(&[])), None);
    assert_eq!(spiffe_id(&with_uris(&[id, "https://example.org/x"])), None);
    assert_eq!(spiffe_id(&with_uris(&["https://example.org/x"])), None);
    let no_sans = CertificateParams::new(Vec::<String>::new()).unwrap();
    assert_eq!(spiffe_id(&der(no_sans)), None);
}

#[test]
fn spiffe_ids_follow_cpp_rules() {
    let long_domain = format!("spiffe://{}/w", "d".repeat(256));
    let long_id = format!("spiffe://d/{}", "w".repeat(2048));
    for (uri, valid) in [
        ("spiffe://example.org/w", true),
        ("spiffe://example.org/w/x", true),
        ("SPIFFE://example.org/w", false),
        ("spiffe://example.org", false),
        ("spiffe://example.org/", false),
        ("spiffe://example.org//w", false),
        (long_domain.as_str(), false),
        (long_id.as_str(), false),
        ("https://example.org/w", false),
    ] {
        assert_eq!(is_spiffe_id(uri), valid, "{uri}");
    }
}

#[test]
fn special_characters_are_escaped() {
    let cases = [
        ("plain", "plain"),
        ("a,b", "a\\,b"),
        ("a+b", "a\\+b"),
        ("say \"hi\"", "say \\\"hi\\\""),
        ("back\\slash", "back\\\\slash"),
        ("<x>;", "\\<x\\>\\;"),
        (" lead", "\\ lead"),
        ("trail ", "trail\\ "),
        ("#hash", "\\#hash"),
        ("mid#dle", "mid#dle"),
        (" ", "\\ "),
        ("", ""),
    ];
    for (raw, escaped) in cases {
        let mut out = String::new();
        escape(raw, &mut out);
        assert_eq!(out, escaped, "{raw:?}");
    }
}

#[test]
fn other_types_are_written_in_hex() {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, "n");
    params.distinguished_name.push(
        DnType::CustomDnType(vec![1, 2, 3, 4]),
        DnValue::Utf8String("v".to_owned()),
    );
    let names = of(&der(params)).unwrap();
    // UTF8String (12), one byte, "v".
    assert_eq!(names, ["1.2.3.4=#0c0176,CN=n"]);
}

#[test]
fn long_values_get_long_lengths() {
    let mut out = String::new();
    hex_der(12, &[b'a'; 200], &mut out);
    assert!(out.starts_with("#0c81c8616161"), "{out}");
    assert_eq!(out.len(), 1 + 2 * (3 + 200));
}

/// Every attribute type with an RFC 2253 short name is written by it.
#[test]
fn every_short_name_is_used() {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.distinguished_name = rcgen::DistinguishedName::new();
    let dn = &mut params.distinguished_name;
    dn.push(DnType::CountryName, "US");
    dn.push(DnType::StateOrProvinceName, "CA");
    dn.push(DnType::LocalityName, "SF");
    dn.push(DnType::OrganizationalUnitName, "eng");
    for (oid, value) in [
        (vec![2, 5, 4, 9], "main st"),
        (vec![0, 9, 2342, 19200300, 100, 1, 25], "example"),
        (vec![0, 9, 2342, 19200300, 100, 1, 1], "u1"),
    ] {
        dn.push(
            DnType::CustomDnType(oid),
            DnValue::Utf8String(value.to_owned()),
        );
    }
    assert_eq!(
        of(&der(params)).unwrap(),
        ["UID=u1,DC=example,STREET=main st,OU=eng,L=SF,ST=CA,C=US"]
    );
}

/// The values of a multi-valued RDN are joined with `+`.
#[test]
fn multi_valued_rdns_join_with_plus() {
    // Name ::= SEQUENCE { SET { CN=a, O=b } }, built by hand: rcgen
    // writes one value per RDN.
    let cn = [0x30, 0x08, 0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x01, b'a'];
    let o = [0x30, 0x08, 0x06, 0x03, 0x55, 0x04, 0x0a, 0x0c, 0x01, b'b'];
    let mut der = vec![0x30, 0x16, 0x31, 0x14];
    der.extend_from_slice(&cn);
    der.extend_from_slice(&o);
    let (_, name) = X509Name::from_der(&der).unwrap();
    assert_eq!(rfc2253(&name), "CN=a+O=b");
}
