//! Interceptors: async checks and edits of a call's metadata.

use std::future::{Future, ready};

use crate::{Request, Status};

/// Sees each call's metadata and extensions before it goes on, and may
/// change them or end the call.
///
/// On the server, it runs before the handler, on the slot that handles the
/// call, and what it returns is what the handler sees. On the client, it
/// runs before the call is sent. A rejection ends the call with that
/// status.
///
/// Unlike tonic's, it is async and takes `&self`, so it can wait (to check
/// a token, say), and it is shared by the calls running at once. A plain
/// closure works too, as in tonic; one that keeps state uses `Cell` or
/// `RefCell`, since it is `Fn`, not `FnMut`.
///
/// ```
/// use grpc_compio::service::Interceptor;
/// use grpc_compio::{Request, Status};
///
/// // A closure, as in tonic.
/// fn check(request: Request<()>) -> Result<Request<()>, Status> {
///     match request.metadata().get("authorization") {
///         Some(token) if token == "Bearer secret" => Ok(request),
///         _ => Err(Status::unauthenticated("no valid token")),
///     }
/// }
///
/// // An async one.
/// struct Lookup;
///
/// impl Interceptor for Lookup {
///     async fn call(&self, request: Request<()>) -> Result<Request<()>, Status> {
///         // ... await a token check ...
///         Ok(request)
///     }
/// }
/// # fn is_interceptor(_: impl Interceptor) {}
/// # is_interceptor(check);
/// # is_interceptor(Lookup);
/// ```
pub trait Interceptor: 'static {
    /// Checks or changes `request`, which carries the call's metadata and
    /// extensions but no message. `Err` ends the call with that status.
    fn call(&self, request: Request<()>) -> impl Future<Output = Result<Request<()>, Status>>;
}

impl<F> Interceptor for F
where
    F: Fn(Request<()>) -> Result<Request<()>, Status> + 'static,
{
    fn call(&self, request: Request<()>) -> impl Future<Output = Result<Request<()>, Status>> {
        ready(self(request))
    }
}
