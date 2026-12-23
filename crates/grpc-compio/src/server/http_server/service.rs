//! [`HttpService`], and the boxed form the routes keep.

use std::future::Future;
use std::pin::Pin;

use http::{Request, Response};

use super::HttpBody;

/// A plain HTTP service of an [`HttpServer`](super::HttpServer): it answers
/// the requests for the path it was added at.
///
/// Shaped like [`Mailbox`](crate::server::Mailbox): `&self`, async, and not
/// `Send`; the future runs on the slot that accepted the connection. There
/// is no error type: a service answers its own errors, with the status it
/// picks. It decides on methods too (`405` for one it doesn't take). Async
/// closures implement it.
///
/// What the connection knows of the client (its address, its TLS
/// certificates) is read with [`HttpRequestExt`](super::HttpRequestExt);
/// what the server's `authenticate` check added is in the request's
/// extensions.
///
/// The future is dropped, unanswered, when the client goes away, and when a
/// shutdown's grace ([`HttpServer::shutdown_grace`](super::HttpServer::shutdown_grace))
/// has passed.
///
/// **A body the service doesn't read** is read past by the server once the
/// service has answered, up to 1 MiB; past that, or if it stops coming for
/// the [`handshake_timeout`](super::HttpServer::handshake_timeout), the
/// connection closes after the response.
///
/// ```
/// use grpc_compio::server::{HttpBody, HttpService};
/// use http::{Request, Response, StatusCode};
///
/// struct Hello;
///
/// impl HttpService for Hello {
///     async fn call(&self, request: Request<HttpBody>) -> Response<HttpBody> {
///         if request.method() != http::Method::GET {
///             let mut answer = Response::new(HttpBody::empty());
///             *answer.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
///             return answer;
///         }
///         Response::new(HttpBody::from("hello\n"))
///     }
/// }
/// ```
pub trait HttpService: 'static {
    /// Answers `request`.
    fn call(&self, request: Request<HttpBody>) -> impl Future<Output = Response<HttpBody>>;
}

impl<F> HttpService for F
where
    F: AsyncFn(Request<HttpBody>) -> Response<HttpBody> + 'static,
{
    fn call(&self, request: Request<HttpBody>) -> impl Future<Output = Response<HttpBody>> {
        self(request)
    }
}

/// The future of one answer.
pub(super) type Answering<'a> = Pin<Box<dyn Future<Output = Response<HttpBody>> + 'a>>;

/// An [`HttpService`], boxed so services of different types share the
/// routes.
pub(super) trait DynHttpService {
    fn call(&self, request: Request<HttpBody>) -> Answering<'_>;
}

impl<S: HttpService> DynHttpService for S {
    fn call(&self, request: Request<HttpBody>) -> Answering<'_> {
        Box::pin(HttpService::call(self, request))
    }
}
