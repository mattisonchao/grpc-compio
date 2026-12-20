//! The names a certificate gives its holder, for matching principals: its
//! URI SANs, its DNS SANs, and its subject as an RFC 2253 string.

use std::fmt::Write;

use x509_parser::prelude::{FromDer, GeneralName, X509Certificate, X509Name};

/// The names of the DER certificate `der`, URI SANs first, then DNS SANs,
/// then the subject. `None` when it doesn't parse.
pub(crate) fn of(der: &[u8]) -> Option<Vec<String>> {
    let (_, cert) = X509Certificate::from_der(der).ok()?;
    let mut uris = Vec::new();
    let mut dns = Vec::new();
    if let Ok(Some(san)) = cert.subject_alternative_name() {
        for name in &san.value.general_names {
            match name {
                GeneralName::URI(uri) => uris.push((*uri).to_owned()),
                GeneralName::DNSName(name) => dns.push((*name).to_owned()),
                _ => {}
            }
        }
    }
    let mut names = uris;
    names.append(&mut dns);
    names.push(rfc2253(cert.subject()));
    Some(names)
}

/// The SPIFFE ID of the DER certificate `der`: its URI SAN when it has
/// exactly one and that URI is a SPIFFE ID, as gRPC C++ sets the
/// `x509_spiffe_id` peer property (`ssl_utils.cc`, `IsSpiffeId`).
pub(crate) fn spiffe_id(der: &[u8]) -> Option<String> {
    let (_, cert) = X509Certificate::from_der(der).ok()?;
    let san = cert.subject_alternative_name().ok()??;
    let mut uris = san
        .value
        .general_names
        .iter()
        .filter_map(|name| match name {
            GeneralName::URI(uri) => Some(*uri),
            _ => None,
        });
    let uri = uris.next()?;
    (uris.next().is_none() && is_spiffe_id(uri)).then(|| uri.to_owned())
}

/// C++'s `IsSpiffeId`: `spiffe://` (case matters), at most 2048 bytes, a
/// trust domain of at most 255 bytes, and a non-empty first path segment.
fn is_spiffe_id(uri: &str) -> bool {
    let mut splits = uri.split('/');
    uri.starts_with("spiffe://")
        && uri.len() <= 2048
        && splits.nth(2).is_some_and(|domain| domain.len() <= 255)
        && splits.next().is_some_and(|workload| !workload.is_empty())
}

/// The short names RFC 2253 gives attribute types, by OID.
fn short_name(oid: &str) -> Option<&'static str> {
    Some(match oid {
        "2.5.4.3" => "CN",
        "2.5.4.7" => "L",
        "2.5.4.8" => "ST",
        "2.5.4.10" => "O",
        "2.5.4.11" => "OU",
        "2.5.4.6" => "C",
        "2.5.4.9" => "STREET",
        "0.9.2342.19200300.100.1.25" => "DC",
        "0.9.2342.19200300.100.1.1" => "UID",
        _ => return None,
    })
}

/// A distinguished name as RFC 2253 writes it: the last RDN first, RDNs
/// joined by `,`, the values of one RDN by `+`.
pub(crate) fn rfc2253(name: &X509Name<'_>) -> String {
    let rdns: Vec<_> = name.iter_rdn().collect();
    let mut out = String::new();
    for (i, rdn) in rdns.iter().rev().enumerate() {
        if i > 0 {
            out.push(',');
        }
        for (j, attribute) in rdn.iter().enumerate() {
            if j > 0 {
                out.push('+');
            }
            let oid = attribute.attr_type().to_id_string();
            match short_name(&oid) {
                Some(short) => out.push_str(short),
                None => out.push_str(&oid),
            }
            out.push('=');
            match attribute.as_str() {
                Ok(text) if short_name(&oid).is_some() => escape(text, &mut out),
                // Types without a short name, and values that aren't text,
                // are written as `#` and the hex of their DER encoding.
                _ => {
                    let value = attribute.attr_value();
                    hex_der(value.tag().0, value.as_bytes(), &mut out);
                }
            }
        }
    }
    out
}

/// Appends `value` with the characters RFC 2253 escapes escaped.
fn escape(value: &str, out: &mut String) {
    let last = value.chars().count().saturating_sub(1);
    for (i, c) in value.chars().enumerate() {
        let special = matches!(c, ',' | '+' | '"' | '\\' | '<' | '>' | ';')
            || (i == 0 && (c == ' ' || c == '#'))
            || (i == last && c == ' ');
        if special {
            out.push('\\');
        }
        out.push(c);
    }
}

/// Appends `#`, then the DER encoding of a universal, primitive value with
/// tag number `tag` and contents `data`, in hex.
fn hex_der(tag: u32, data: &[u8], out: &mut String) {
    out.push('#');
    let mut der = vec![tag as u8];
    let len = data.len();
    if len < 0x80 {
        der.push(len as u8);
    } else {
        let bytes: Vec<u8> = len
            .to_be_bytes()
            .into_iter()
            .skip_while(|&b| b == 0)
            .collect();
        der.push(0x80 | bytes.len() as u8);
        der.extend(bytes);
    }
    der.extend_from_slice(data);
    for byte in der {
        let _ = write!(out, "{byte:02x}");
    }
}

#[cfg(test)]
mod tests {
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
}
