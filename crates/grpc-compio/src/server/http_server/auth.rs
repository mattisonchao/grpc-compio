//! The [`Authenticate`] check of an [`HttpServer`](super::HttpServer), and
//! how its refusals are answered over HTTP.

use std::future::Future;
use std::pin::Pin;

use http::header::WWW_AUTHENTICATE;
use http::{HeaderValue, Response, StatusCode};

use super::HttpBody;
use crate::server::{Authenticate, RequestHead};
use crate::{Code, Status};

/// The future of one check.
pub(super) type Checking<'a> = Pin<Box<dyn Future<Output = Result<(), Status>> + 'a>>;

/// An [`Authenticate`], boxed.
pub(super) trait DynAuthenticate {
    fn authenticate<'a>(&'a self, request: &'a mut RequestHead<'_>) -> Checking<'a>;
}

impl<A: Authenticate> DynAuthenticate for A {
    fn authenticate<'a>(&'a self, request: &'a mut RequestHead<'_>) -> Checking<'a> {
        Box::pin(Authenticate::authenticate(self, request))
    }
}

/// The answer to a request the check refused with `status`: 401 with a
/// `WWW-Authenticate` challenge (the status's `www-authenticate` metadata,
/// else `Bearer`) for `Unauthenticated`, 403 for `PermissionDenied`, 503
/// for `Unavailable`, 500 for the rest. The body is empty: the status's
/// message stays in the server's logs.
pub(super) fn refusal(status: &Status) -> Response<HttpBody> {
    let code = match status.code() {
        Code::Unauthenticated => StatusCode::UNAUTHORIZED,
        Code::PermissionDenied => StatusCode::FORBIDDEN,
        Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let mut answer = status_only(code);
    if code == StatusCode::UNAUTHORIZED {
        let challenge = status
            .metadata()
            .get("www-authenticate")
            .and_then(|value| HeaderValue::from_bytes(value.as_bytes()).ok())
            .unwrap_or(HeaderValue::from_static("Bearer"));
        answer.headers_mut().insert(WWW_AUTHENTICATE, challenge);
    }
    answer
}

/// An answer with `code` and no body.
pub(super) fn status_only(code: StatusCode) -> Response<HttpBody> {
    let mut answer = Response::new(HttpBody::empty());
    *answer.status_mut() = code;
    answer
}

#[cfg(test)]
mod tests;
