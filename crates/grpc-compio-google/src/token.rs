//! Shared pieces: OAuth token responses, the metadata server, JSON fields.

use std::ffi::OsString;
use std::path::Path;
use std::time::Duration;

use http::Uri;
use serde_json::{Map, Value};

use crate::cache::{FetchResult, Token};
use crate::error::CredentialsError;
use crate::http::{HttpClient, Request, Response};

/// The metadata server, when nothing overrides it. The trailing dot keeps
/// resolvers from appending search domains, as in gRPC C++.
pub(crate) const DEFAULT_METADATA_HOST: &str = "metadata.google.internal.";
/// Names the metadata server's `host[:port]` in place of the default.
pub(crate) const METADATA_HOST_ENV: &str = "GCE_METADATA_HOST";

/// The metadata server's base URI, or why it's invalid. The error is kept
/// and fails each fetch, rather than silently using the default.
pub(crate) type MetadataServer = Result<Uri, String>;

/// Reads an environment variable, empty counting as unset. Code takes one
/// so tests can pass their own (setting the process's is `unsafe`).
pub(crate) type Env<'a> = &'a dyn Fn(&str) -> Option<OsString>;

/// The process environment.
pub(crate) fn process_env(name: &str) -> Option<OsString> {
    std::env::var_os(name).filter(|v| !v.is_empty())
}

/// The metadata server: `GCE_METADATA_HOST` if set, else the default.
pub(crate) fn metadata_server_from_env(env: Env<'_>) -> MetadataServer {
    match env(METADATA_HOST_ENV) {
        Some(host) => match host.to_str() {
            Some(host) => metadata_server_from_host(host),
            None => Err(format!("{METADATA_HOST_ENV} is not UTF-8")),
        },
        None => metadata_server_from_host(DEFAULT_METADATA_HOST),
    }
}

/// `http://<host>`.
pub(crate) fn metadata_server_from_host(host: &str) -> MetadataServer {
    format!("http://{host}")
        .parse()
        .map_err(|e| format!("invalid {METADATA_HOST_ENV} {host:?}: {e}"))
}

/// `base` with `path_and_query` in place of its path.
pub(crate) fn join(base: &Uri, path_and_query: &str) -> Result<Uri, String> {
    let mut parts = base.clone().into_parts();
    parts.path_and_query = Some(
        path_and_query
            .parse()
            .map_err(|e| format!("invalid path {path_and_query:?}: {e}"))?, // coverage: unreachable (every caller passes a constant path that parses)
    );
    Uri::from_parts(parts).map_err(|e| format!("invalid URI: {e}"))
}

/// A GET of `path_and_query` on the metadata server.
pub(crate) async fn metadata_get(
    client: &HttpClient,
    server: &MetadataServer,
    path_and_query: &str,
) -> Result<Response, String> {
    let base = server.as_ref().map_err(Clone::clone)?;
    let uri = join(base, path_and_query)?;
    let response = client
        .send(Request::get(uri.clone()).header("Metadata-Flavor", "Google"))
        .await
        .map_err(|e| format!("metadata server {uri}: {e}"))?;
    ok(&uri, response)
}

/// `response` if its status is 200, else an error naming `uri`.
pub(crate) fn ok(uri: &Uri, response: Response) -> Result<Response, String> {
    if response.status == 200 {
        return Ok(response);
    }
    let body = String::from_utf8_lossy(&response.body);
    let body: String = body.chars().take(200).collect();
    Err(format!("{uri} answered {}: {body}", response.status))
}

/// The token in an OAuth 2.0 token response (RFC 6749 5.1, and RFC 8693's
/// for STS): `<token_type> <access_token>`, valid for `expires_in` seconds.
pub(crate) fn parse_token_response(body: &[u8]) -> FetchResult {
    let json: Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid token response: {e}"))?;
    let access_token = json
        .get("access_token")
        .and_then(Value::as_str)
        .ok_or("the token response has no access_token")?;
    let expires_in = json
        .get("expires_in")
        .and_then(Value::as_u64)
        .ok_or("the token response has no valid expires_in")?;
    let token_type = json
        .get("token_type")
        .and_then(Value::as_str)
        .unwrap_or("Bearer");
    Token::new(
        &format!("{token_type} {access_token}"),
        Duration::from_secs(expires_in),
    )
}

/// `json` parsed as an object.
pub(crate) fn json_object(json: &[u8]) -> Result<Map<String, Value>, CredentialsError> {
    match serde_json::from_slice(json) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(_) => Err(CredentialsError::InvalidJson {
            reason: "not a JSON object".to_owned(),
        }),
        Err(e) => Err(CredentialsError::InvalidJson {
            reason: e.to_string(),
        }),
    }
}

/// The string field `name`, if present.
pub(crate) fn optional_str(
    map: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<String>, CredentialsError> {
    match map.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(CredentialsError::InvalidJson {
            reason: format!("{name} is not a string"),
        }),
    }
}

/// The string field `name`.
pub(crate) fn required_str(
    map: &Map<String, Value>,
    name: &'static str,
) -> Result<String, CredentialsError> {
    optional_str(map, name)?.ok_or(CredentialsError::MissingField(name))
}

/// Checks that the file's `type` is `expected`.
pub(crate) fn check_type(map: &Map<String, Value>, expected: &str) -> Result<(), CredentialsError> {
    let ty = required_str(map, "type")?;
    if ty == expected {
        Ok(())
    } else {
        Err(CredentialsError::UnsupportedType(ty))
    }
}

/// `uri` parsed, with an `http` or `https` scheme.
pub(crate) fn parse_http_uri(uri: &str) -> Result<Uri, CredentialsError> {
    let parsed: Uri = uri
        .parse()
        .map_err(|e| CredentialsError::InvalidUri(format!("{uri:?}: {e}")))?;
    check_http_uri(&parsed)?;
    Ok(parsed)
}

/// Fails unless `uri` is `http` or `https` with a host.
pub(crate) fn check_http_uri(uri: &Uri) -> Result<(), CredentialsError> {
    match uri.scheme_str() {
        Some("http" | "https") if uri.host().is_some() => Ok(()),
        _ => Err(CredentialsError::InvalidUri(format!(
            "{uri} is not an http or https URI"
        ))),
    }
}

/// The file at `path`, from the real disk.
pub(crate) fn read_file(path: &Path) -> Result<Vec<u8>, CredentialsError> {
    grpc_compio::rt::on_the_real_disk(|| std::fs::read(path)).map_err(|source| {
        CredentialsError::Io {
            path: path.to_owned(),
            source,
        }
    })
}
