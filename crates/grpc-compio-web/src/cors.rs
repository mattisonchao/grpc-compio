//! CORS (the Fetch standard's cross-origin checks) for browsers calling a
//! server on another origin: preflight answers and response headers.

use std::time::Duration;

use bytes::Bytes;
use http::header::{
    ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_MAX_AGE,
    ACCESS_CONTROL_REQUEST_HEADERS, ACCESS_CONTROL_REQUEST_METHOD, ORIGIN, VARY,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Response, StatusCode};

/// The request headers a grpc-web client sends, always allowed.
const DEFAULT_ALLOW_HEADERS: [&str; 5] = [
    "content-type",
    "x-grpc-web",
    "x-user-agent",
    "grpc-timeout",
    "grpc-accept-encoding",
];

/// The response headers a browser lets the client read, always exposed:
/// a Trailers-Only answer carries the status in them.
const DEFAULT_EXPOSE_HEADERS: [&str; 4] = [
    "grpc-status",
    "grpc-message",
    "grpc-status-details-bin",
    "grpc-encoding",
];

/// How long a browser may keep a preflight answer, by default.
const DEFAULT_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// Which origins may call.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Origins {
    Any,
    List(Vec<String>),
}

/// Which request headers a preflight allows.
#[derive(Debug, Clone, PartialEq, Eq)]
enum AllowHeaders {
    /// Whatever the browser asks for.
    Requested,
    /// grpc-web's own headers and these.
    List(Vec<HeaderName>),
}

/// CORS settings: which origins may call the server from a browser, and
/// what they may send and read.
///
/// [`Cors::new`] lets any origin call, with any request header; name the
/// origins with [`allow_origins`](Self::allow_origins) and the headers
/// with [`allow_headers`](Self::allow_headers) to narrow it.
///
/// A preflight request (`OPTIONS` with `Origin` and
/// `Access-Control-Request-Method`) gets `204 No Content` with the
/// allowed methods (`POST`), headers and max age; a request from an origin
/// not allowed gets `403 Forbidden`. A request without `Origin` (not from
/// a browser, or same-origin) is served without CORS headers.
///
/// ```
/// use std::time::Duration;
/// use grpc_compio_web::Cors;
///
/// let cors = Cors::new()
///     .allow_origins(["https://app.example.com"])
///     .allow_credentials(true)
///     .allow_headers([http::header::AUTHORIZATION])
///     .max_age(Duration::from_secs(600));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cors {
    origins: Origins,
    allow_headers: AllowHeaders,
    expose_headers: Vec<HeaderName>,
    allow_credentials: bool,
    max_age: Option<Duration>,
}

impl Default for Cors {
    fn default() -> Self {
        Cors::new()
    }
}

/// What CORS makes of a request.
#[derive(Debug)]
pub(crate) enum Decision {
    /// Not a cross-origin request (no `Origin`): no CORS headers.
    SameOrigin,
    /// An allowed origin: the response gets these headers.
    Allowed(HeaderMap),
    /// A preflight, or a refused origin: answered with this.
    Answer(Response<Bytes>),
}

impl Cors {
    /// Any origin may call, with any request header; credentials are not
    /// allowed; preflight answers are kept for 24 hours.
    pub fn new() -> Self {
        Cors {
            origins: Origins::Any,
            allow_headers: AllowHeaders::Requested,
            expose_headers: Vec::new(),
            allow_credentials: false,
            max_age: Some(DEFAULT_MAX_AGE),
        }
    }

    /// Only these origins may call (`https://app.example.com`: scheme,
    /// host and port, as browsers send `Origin`). Each call adds to the
    /// list.
    pub fn allow_origins<I, S>(mut self, origins: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let added = origins.into_iter().map(Into::into);
        match &mut self.origins {
            Origins::List(list) => list.extend(added),
            Origins::Any => self.origins = Origins::List(added.collect()),
        }
        self
    }

    /// Allows these request headers (custom metadata, `authorization`) on
    /// top of grpc-web's own (`content-type`, `x-grpc-web`,
    /// `x-user-agent`, `grpc-timeout`, `grpc-accept-encoding`), instead of
    /// whatever the browser asks for. Each call adds to the list.
    pub fn allow_headers<I>(mut self, headers: I) -> Self
    where
        I: IntoIterator<Item = HeaderName>,
    {
        let added = headers.into_iter();
        match &mut self.allow_headers {
            AllowHeaders::List(list) => list.extend(added),
            AllowHeaders::Requested => self.allow_headers = AllowHeaders::List(added.collect()),
        }
        self
    }

    /// Lets the client read these response headers (custom metadata) too;
    /// the gRPC status headers are always exposed. Each call adds to the
    /// list.
    pub fn expose_headers<I>(mut self, headers: I) -> Self
    where
        I: IntoIterator<Item = HeaderName>,
    {
        self.expose_headers.extend(headers);
        self
    }

    /// Whether browsers may send cookies and HTTP authentication with
    /// calls (`Access-Control-Allow-Credentials`). Off by default.
    pub fn allow_credentials(mut self, allow: bool) -> Self {
        self.allow_credentials = allow;
        self
    }

    /// How long a browser may keep a preflight answer; `None` leaves it
    /// to the browser. 24 hours by default.
    pub fn max_age(mut self, max_age: impl Into<Option<Duration>>) -> Self {
        self.max_age = max_age.into();
        self
    }

    /// Decides for a request with `head`.
    pub(crate) fn decide(&self, head: &http::request::Parts) -> Decision {
        let Some(origin) = head.headers.get(ORIGIN) else {
            return Decision::SameOrigin;
        };
        let preflight = head.method == Method::OPTIONS
            && head.headers.contains_key(ACCESS_CONTROL_REQUEST_METHOD);
        if !self.allows(origin) {
            return Decision::Answer(answer(StatusCode::FORBIDDEN, HeaderMap::new()));
        }
        let mut headers = HeaderMap::new();
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
        headers.insert(VARY, HeaderValue::from_static("origin"));
        if self.allow_credentials {
            headers.insert(
                ACCESS_CONTROL_ALLOW_CREDENTIALS,
                HeaderValue::from_static("true"),
            );
        }
        if !preflight {
            let exposed = DEFAULT_EXPOSE_HEADERS
                .iter()
                .copied()
                .chain(self.expose_headers.iter().map(HeaderName::as_str));
            headers.insert(ACCESS_CONTROL_EXPOSE_HEADERS, join(exposed));
            return Decision::Allowed(headers);
        }
        headers.insert(
            ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("POST, OPTIONS"),
        );
        let allowed = match &self.allow_headers {
            AllowHeaders::Requested => head.headers.get(ACCESS_CONTROL_REQUEST_HEADERS).cloned(),
            AllowHeaders::List(list) => {
                let names = DEFAULT_ALLOW_HEADERS
                    .iter()
                    .copied()
                    .chain(list.iter().map(HeaderName::as_str));
                Some(join(names))
            }
        };
        if let Some(allowed) = allowed {
            headers.insert(ACCESS_CONTROL_ALLOW_HEADERS, allowed);
        }
        if let Some(max_age) = self.max_age {
            headers.insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from(max_age.as_secs()));
        }
        Decision::Answer(answer(StatusCode::NO_CONTENT, headers))
    }

    fn allows(&self, origin: &HeaderValue) -> bool {
        match &self.origins {
            Origins::Any => true,
            Origins::List(list) => list
                .iter()
                .any(|allowed| allowed.as_bytes() == origin.as_bytes()),
        }
    }
}

/// `names`, comma-separated.
fn join<'a>(names: impl Iterator<Item = &'a str>) -> HeaderValue {
    let joined = names.collect::<Vec<_>>().join(", ");
    // Header names are header-safe text.
    HeaderValue::try_from(joined).expect("header names make a valid header value")
}

/// An empty response with `status` and `headers`.
fn answer(status: StatusCode, headers: HeaderMap) -> Response<Bytes> {
    let mut response = Response::new(Bytes::new());
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

#[cfg(test)]
mod tests;
