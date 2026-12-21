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
mod tests;
