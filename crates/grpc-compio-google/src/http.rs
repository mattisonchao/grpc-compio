//! A small HTTP/1.1 client for metadata servers and OAuth token endpoints.
//!
//! The request writer and the response parser are sans-IO ([`encode`],
//! [`parse`]); [`HttpClient`] runs them over `grpc_compio::rt::TcpStream`,
//! with tokio-rustls for `https`, so it works on compio and under compio-sim.
//! One request per connection (`Connection: close`).

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use grpc_compio::rt;
use http::Uri;
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The most a response head may take.
const MAX_HEAD: usize = 16 * 1024;
/// The most a response body may take.
const MAX_BODY: usize = 1024 * 1024;
/// The most headers a response may have.
const MAX_HEADERS: usize = 64;

/// A request.
#[derive(Debug, Clone)]
pub(crate) struct Request {
    pub(crate) method: &'static str,
    pub(crate) uri: Uri,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
}

impl Request {
    /// A `GET` of `uri`.
    pub(crate) fn get(uri: Uri) -> Self {
        Request {
            method: "GET",
            uri,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// A `POST` of a form to `uri`.
    pub(crate) fn post_form(uri: Uri, form: &[(&str, &str)]) -> Self {
        Request {
            method: "POST",
            uri,
            headers: vec![(
                "Content-Type".to_owned(),
                "application/x-www-form-urlencoded".to_owned(),
            )],
            body: form_encode(form).into_bytes(),
        }
    }

    /// Adds a header.
    pub(crate) fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

/// A response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Response {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
}

impl Response {
    /// The first header named `name`, ignoring case.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// Why a request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HttpError(pub(crate) String);

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn err(message: impl Into<String>) -> HttpError {
    HttpError(message.into())
}

/// `application/x-www-form-urlencoded`.
pub(crate) fn form_encode(form: &[(&str, &str)]) -> String {
    form.iter()
        .map(|(k, v)| format!("{}={}", query_encode(k), query_encode(v)))
        .collect::<Vec<_>>()
        .join("&")
}

/// Percent-encodes everything but RFC 3986's unreserved characters.
pub(crate) fn query_encode(s: &str) -> String {
    const SET: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');
    percent_encoding::utf8_percent_encode(s, SET).to_string()
}

/// The bytes of `request`.
pub(crate) fn encode(request: &Request) -> Result<Vec<u8>, HttpError> {
    let authority = request
        .uri
        .authority()
        .ok_or_else(|| err(format!("URI {} has no host", request.uri)))?;
    let target = request
        .uri
        .path_and_query()
        .map_or("/", |p| p.as_str())
        .to_owned();
    let target = if target.is_empty() {
        "/".to_owned() // coverage: unreachable (the http crate never yields an empty path)
    } else {
        target
    };
    let mut out = format!(
        "{} {target} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\nContent-Length: {}\r\n",
        request.method,
        request.body.len()
    );
    for (name, value) in &request.headers {
        if value.bytes().any(|b| b == b'\r' || b == b'\n') {
            return Err(err(format!("header {name} has a line break")));
        }
        out.push_str(name);
        out.push_str(": ");
        out.push_str(value);
        out.push_str("\r\n");
    }
    out.push_str("\r\n");
    let mut bytes = out.into_bytes();
    bytes.extend_from_slice(&request.body);
    Ok(bytes)
}

/// Parses a response from `buf`, everything read so far; `eof` says the
/// peer closed. `Ok(None)` means more bytes are needed.
pub(crate) fn parse(buf: &[u8], eof: bool) -> Result<Option<Response>, HttpError> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut head = httparse::Response::new(&mut headers);
    let head_len = match head.parse(buf) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => {
            if buf.len() > MAX_HEAD {
                return Err(err("response head too large"));
            }
            if eof {
                return Err(err("connection closed before the response head ended"));
            }
            return Ok(None);
        }
        Err(e) => return Err(err(format!("invalid response: {e}"))),
    };
    if head_len > MAX_HEAD {
        return Err(err("response head too large"));
    }
    let status = head.code.unwrap_or_default();
    let mut owned = Vec::with_capacity(head.headers.len());
    for h in head.headers.iter() {
        let value = std::str::from_utf8(h.value)
            .map_err(|_| err(format!("header {} is not UTF-8", h.name)))?;
        owned.push((h.name.to_owned(), value.trim().to_owned()));
    }
    let response = Response {
        status,
        headers: owned,
        body: Vec::new(),
    };
    let rest = &buf[head_len..];
    let body = if (100..200).contains(&status) {
        return Err(err(format!("unexpected interim response {status}")));
    } else if status == 204 || status == 304 {
        Some(Vec::new())
    } else if response
        .header("transfer-encoding")
        .is_some_and(|te| te.to_ascii_lowercase().contains("chunked"))
    {
        parse_chunked(rest, eof)?
    } else if let Some(len) = response.header("content-length") {
        let len: usize = len
            .parse()
            .map_err(|_| err(format!("invalid content-length {len:?}")))?;
        if len > MAX_BODY {
            return Err(err("response body too large"));
        }
        if rest.len() >= len {
            Some(rest[..len].to_vec())
        } else if eof {
            return Err(err("connection closed before the response body ended"));
        } else {
            None
        }
    } else {
        if rest.len() > MAX_BODY {
            return Err(err("response body too large"));
        }
        eof.then(|| rest.to_vec())
    };
    Ok(body.map(|body| Response { body, ..response }))
}

/// A chunked body from `buf`; `Ok(None)` means more bytes are needed.
fn parse_chunked(mut buf: &[u8], eof: bool) -> Result<Option<Vec<u8>>, HttpError> {
    let more = |eof: bool| {
        if eof {
            Err(err("connection closed before the chunked body ended"))
        } else {
            Ok(None)
        }
    };
    let mut body = Vec::new();
    loop {
        let Some(line_end) = find_crlf(buf) else {
            return more(eof);
        };
        let line = std::str::from_utf8(&buf[..line_end]).map_err(|_| err("invalid chunk size"))?;
        let size = line.split(';').next().unwrap_or_default().trim();
        let size = usize::from_str_radix(size, 16)
            .map_err(|_| err(format!("invalid chunk size {size:?}")))?;
        buf = &buf[line_end + 2..];
        if size == 0 {
            // Trailers, up to an empty line.
            loop {
                let Some(end) = find_crlf(buf) else {
                    return more(eof);
                };
                buf = &buf[end + 2..];
                if end == 0 {
                    return Ok(Some(body));
                }
            }
        }
        if body.len() + size > MAX_BODY {
            return Err(err("response body too large"));
        }
        if buf.len() < size + 2 {
            return more(eof);
        }
        if &buf[size..size + 2] != b"\r\n" {
            return Err(err("chunk not followed by CRLF"));
        }
        body.extend_from_slice(&buf[..size]);
        buf = &buf[size + 2..];
    }
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

/// Sends requests: plain TCP for `http`, TLS for `https`.
#[derive(Clone)]
pub(crate) struct HttpClient {
    /// The TLS config; `None` uses [`default_tls`].
    tls: Option<Arc<ClientConfig>>,
    /// How long a whole exchange may take.
    timeout: Duration,
}

impl fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpClient")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl Default for HttpClient {
    fn default() -> Self {
        HttpClient {
            tls: None,
            timeout: Duration::from_secs(30),
        }
    }
}

impl HttpClient {
    /// A client that trusts only `roots`.
    #[cfg(test)]
    pub(crate) fn with_roots(roots: RootCertStore) -> Self {
        HttpClient {
            tls: Some(Arc::new(tls_config(roots))),
            ..Self::default()
        }
    }

    /// The same client with exchanges bounded by `timeout`.
    pub(crate) fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sends `request` and reads the whole response.
    pub(crate) async fn send(&self, request: Request) -> Result<Response, HttpError> {
        match rt::timeout(self.timeout, self.exchange(request)).await {
            Ok(result) => result,
            Err(_) => Err(err(format!("timed out after {:?}", self.timeout))),
        }
    }

    async fn exchange(&self, request: Request) -> Result<Response, HttpError> {
        let bytes = encode(&request)?;
        let uri = &request.uri;
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err(err(format!("URI {uri} is not http or https"))),
        };
        // `encode` checked the authority.
        let host = uri.host().unwrap_or_default();
        let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });
        let stream = connect(host, port).await?;
        if https {
            let config = match &self.tls {
                Some(config) => config.clone(),
                None => default_tls(),
            };
            let name = host.trim_start_matches('[').trim_end_matches(']');
            let name = ServerName::try_from(name.to_owned())
                .map_err(|e| err(format!("invalid server name {name:?}: {e}")))?;
            let tls = tokio_rustls::TlsConnector::from(config)
                .connect(name, stream)
                .await
                .map_err(|e| err(format!("TLS handshake with {host}: {e}")))?;
            roundtrip(tls, &bytes).await
        } else {
            roundtrip(stream, &bytes).await
        }
    }
}

/// Connects to the first address of `host` that answers.
async fn connect(host: &str, port: u16) -> Result<rt::TcpStream, HttpError> {
    let literal = host.trim_start_matches('[').trim_end_matches(']');
    let addrs = match literal.parse::<IpAddr>() {
        Ok(ip) => vec![SocketAddr::new(ip, port)],
        Err(_) => rt::lookup_host(host, port)
            .await
            .map_err(|e| err(format!("cannot resolve {host}: {e}")))?,
    };
    let mut last = err(format!("{host} has no addresses"));
    for addr in addrs {
        match rt::TcpStream::connect(addr).await {
            Ok(stream) => return Ok(stream),
            Err(e) => last = err(format!("cannot connect to {addr}: {e}")),
        }
    }
    Err(last)
}

async fn roundtrip<S>(mut stream: S, request: &[u8]) -> Result<Response, HttpError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let io = |e: std::io::Error| err(format!("I/O: {e}"));
    stream.write_all(request).await.map_err(io)?;
    stream.flush().await.map_err(io)?;
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk).await.map_err(io)?;
        buf.extend_from_slice(&chunk[..n]);
        if let Some(response) = parse(&buf, n == 0)? {
            return Ok(response);
        }
    }
}

/// rustls deprecated its ring provider (no post-quantum key exchange);
/// grpc-compio keeps ring, which builds without CMake.
#[allow(deprecated)]
fn tls_config(roots: RootCertStore) -> ClientConfig {
    ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("ring supports the default protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

/// The TLS config for token endpoints: the OS trust store, or Mozilla's
/// roots when it has none. Built once per process.
fn default_tls() -> Arc<ClientConfig> {
    static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let mut roots = RootCertStore::empty();
            let found = rt::on_the_real_disk(rustls_native_certs::load_native_certs);
            roots.add_parsable_certificates(found.certs);
            if roots.is_empty() {
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()); // coverage: platform (only on hosts without native root certificates)
            }
            Arc::new(tls_config(roots))
        })
        .clone()
}
