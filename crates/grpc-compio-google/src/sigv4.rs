//! AWS Signature Version 4, as gRPC C++'s `AwsRequestSigner` computes it for
//! the AWS credential source of external account credentials.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use http::Uri;
use ring::{digest, hmac};

/// AWS credentials: an access key, its secret, and the session token of
/// temporary credentials.
#[derive(Clone)]
pub(crate) struct AwsKeys {
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) token: Option<String>,
}

/// The headers that sign a request: `Authorization`, `host`, `x-amz-date`,
/// and `x-amz-security-token` with a session token, plus `extra` (names
/// lowercased), as C++ returns them.
///
/// `amz_date` is the request time as `YYYYMMDDTHHMMSSZ`. The service is the
/// host's first label without `-fips`, the canonical query is the URI's
/// query as is, and the payload is empty unless given.
pub(crate) fn sign(
    keys: &AwsKeys,
    method: &str,
    uri: &Uri,
    region: &str,
    payload: &str,
    extra: &[(&str, &str)],
    amz_date: &str,
) -> BTreeMap<String, String> {
    let authority = uri.authority().map_or("", |a| a.as_str());
    let mut headers = BTreeMap::new();
    headers.insert("host".to_owned(), authority.to_owned());
    if let Some(token) = keys.token.as_ref().filter(|t| !t.is_empty()) {
        headers.insert("x-amz-security-token".to_owned(), token.clone());
    }
    for (name, value) in extra {
        headers.insert(name.to_ascii_lowercase(), (*value).to_owned());
    }
    headers.insert("x-amz-date".to_owned(), amz_date.to_owned());

    let path = match uri.path() {
        "" => "/",
        path => path,
    };
    let canonical_headers: String = headers
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
    let signed_headers = headers.keys().cloned().collect::<Vec<_>>().join(";");
    let canonical_request = format!(
        "{method}\n{path}\n{}\n{canonical_headers}\n{signed_headers}\n{}",
        uri.query().unwrap_or(""),
        sha256_hex(payload.as_bytes())
    );

    let date = &amz_date[..amz_date.len().min(8)];
    let host_label = authority.split('.').next().unwrap_or("");
    let service = host_label.strip_suffix("-fips").unwrap_or(host_label);
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let key = [date, region, service, "aws4_request"].iter().fold(
        format!("AWS4{}", keys.secret_access_key).into_bytes(),
        |key, part| hmac_sha256(&key, part.as_bytes()),
    );
    let signature = hex(&hmac_sha256(&key, string_to_sign.as_bytes()));
    headers.insert(
        "Authorization".to_owned(),
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            keys.access_key_id
        ),
    );
    headers
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), message)
        .as_ref()
        .to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, data).as_ref())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// `x-amz-date` for `secs` since the Unix epoch: `YYYYMMDDTHHMMSSZ`.
pub(crate) fn amz_date(secs: u64) -> String {
    let (year, month, day) = crate::time::civil_from_days((secs / 86_400) as i64);
    let rem = secs % 86_400;
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        rem / 3600,
        rem / 60 % 60,
        rem % 60
    )
}
