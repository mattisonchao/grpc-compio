//! [`Authenticate`]: a check of who sends a request, which may wait, before
//! the server does anything for it.

use std::fmt;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;
use std::time::Instant;

use http::request::Parts;

use super::builder::{HandlerPanics, PanicSlot};
use super::call::SHUTDOWN_CANCELLED;
use super::shutdown::Watch;
use super::stream::ServerStream;
use crate::metadata::MetadataMap;
use crate::request::Connection;
use crate::service::{HANDLER_PANICKED, Interceptor, InterceptorLayer, panic_message};
use crate::{Request, Status, rt};

/// Checks who sends a request, before the server does anything for it: a
/// token, say, whose keys it may have to fetch.
///
/// Set one with [`Server::authenticate`](super::Server::authenticate). It
/// runs on the slot that accepted the call, before the router and the
/// placement, and before any of the body is read. `Ok` lets the request go
/// on, with what the check added to its [extensions](RequestHead::extensions_mut):
/// the caller's identity, which the handler finds in
/// [`Request::extensions`], on whichever slot it runs. `Err` answers the
/// request with that status.
///
/// While it waits, the call holds up no other. The call's deadline, a reset
/// by the client and the end of a shutdown's grace end the wait; the check is
/// dropped then. A panic ends the call as a handler's does
/// ([`Server::handler_panics`](super::Server::handler_panics)).
///
/// # Which check to use
///
/// - [`CallFilter`](super::CallFilter) turns calls away at once, from their
///   head: by a header, a quota or the peer. It can't wait or add anything,
///   and runs first.
/// - `Authenticate` may wait, and can add an identity. It runs next, before
///   the call is routed: a caller it refuses makes the server read, place
///   and hand over nothing.
/// - [`Interceptor`] runs last, on the slot that handles the call, and may
///   also change its metadata: for what belongs to one service, or needs
///   that slot's state.
///
/// An [`InterceptorLayer`] is one too: give it to
/// [`Server::authenticate`](super::Server::authenticate) to run an existing
/// interceptor as this check.
///
/// ```
/// use std::sync::Arc;
///
/// use grpc_compio::Status;
/// use grpc_compio::server::{Authenticate, RequestHead, Server};
///
/// #[derive(Clone, Debug, PartialEq)]
/// struct User(String);
///
/// #[derive(Clone)]
/// struct Tokens(Arc<str>);
///
/// impl Authenticate for Tokens {
///     async fn authenticate(&self, request: &mut RequestHead<'_>) -> Result<(), Status> {
///         // ... await the keys ...
///         match request.headers().get("authorization") {
///             Some(token) if token == &*self.0 => {
///                 request.extensions_mut().insert(User("ann".to_owned()));
///                 Ok(())
///             }
///             _ => Err(Status::unauthenticated("no valid token")),
///         }
///     }
/// }
///
/// let server = Server::builder().authenticate(Tokens("Bearer secret".into()));
/// // An async closure or function is a check too.
/// let server = Server::builder().authenticate(async |request: &mut RequestHead<'_>| {
///     request.extensions_mut().insert(User("anyone".to_owned()));
///     Ok(())
/// });
/// ```
pub trait Authenticate: 'static {
    /// `Ok` lets `request` go on, with what was added to its extensions;
    /// `Err` answers it with that status.
    fn authenticate(
        &self,
        request: &mut RequestHead<'_>,
    ) -> impl Future<Output = Result<(), Status>>;
}

impl<F> Authenticate for F
where
    F: AsyncFn(&mut RequestHead<'_>) -> Result<(), Status> + 'static,
{
    async fn authenticate(&self, request: &mut RequestHead<'_>) -> Result<(), Status> {
        self(request).await
    }
}

/// A request without its body, as an [`Authenticate`] check sees it: a gRPC
/// call's, or a plain HTTP request's.
#[derive(Debug)]
pub struct RequestHead<'a> {
    parts: &'a mut Parts,
    deadline: Option<Instant>,
}

impl<'a> RequestHead<'a> {
    /// The request with this head: for tests, and for checking requests
    /// outside a server.
    pub fn new(parts: &'a mut Parts) -> Self {
        RequestHead {
            parts,
            deadline: None,
        }
    }

    fn connection(&self) -> Connection<'_> {
        Connection(&self.parts.extensions)
    }

    /// The HTTP method: always `POST` for a gRPC call.
    pub fn method(&self) -> &http::Method {
        &self.parts.method
    }

    /// The request's URI.
    pub fn uri(&self) -> &http::Uri {
        &self.parts.uri
    }

    /// The URI's path: `/package.Service/Method` for a gRPC call.
    pub fn path(&self) -> &str {
        self.parts.uri.path()
    }

    /// The `:authority` (or `host`), if any.
    pub fn authority(&self) -> Option<&str> {
        super::builder::authority_of(self.parts)
    }

    /// The headers: a gRPC call's metadata. A check can't change them.
    pub fn headers(&self) -> &http::HeaderMap {
        &self.parts.headers
    }

    /// The server's address of the connection.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.connection().local_addr()
    }

    /// The client's address.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.connection().remote_addr()
    }

    /// How the connection is secured.
    pub fn auth_info(&self) -> Option<crate::credentials::AuthInfo> {
        self.connection().auth_info()
    }

    /// The client's certificate chain, leaf first, over mutual TLS.
    #[cfg(feature = "tls")]
    pub fn peer_certs(
        &self,
    ) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        self.connection().peer_certs()
    }

    /// What travels with the request to its handler.
    pub fn extensions(&self) -> &http::Extensions {
        &self.parts.extensions
    }

    /// What travels with the request to its handler, to add the caller's
    /// identity to: a type of your own, so nothing else replaces it.
    pub fn extensions_mut(&mut self) -> &mut http::Extensions {
        &mut self.parts.extensions
    }
}

/// An [`Interceptor`] as an [`Authenticate`] check, so an application moves
/// it before routing by changing one line: from `.layer(..)` to
/// `.authenticate(..)`.
///
/// It works as it did, only earlier: what it changes in the call's metadata
/// and extensions reaches the handler, though a [`RequestHead`] doesn't let
/// other checks change headers.
///
/// ```
/// use grpc_compio::server::Server;
/// use grpc_compio::service::InterceptorLayer;
/// use grpc_compio::{Request, Status};
///
/// fn check(request: Request<()>) -> Result<Request<()>, Status> {
///     match request.metadata().get("authorization") {
///         Some(token) if token == "Bearer secret" => Ok(request),
///         _ => Err(Status::unauthenticated("no valid token")),
///     }
/// }
///
/// let server = Server::builder().authenticate(InterceptorLayer::new(check));
/// ```
impl<I: Interceptor> Authenticate for InterceptorLayer<I> {
    async fn authenticate(&self, head: &mut RequestHead<'_>) -> Result<(), Status> {
        // Copies: the head of a call that is refused, or given up on
        // meanwhile, stays whole for the observer.
        let metadata = MetadataMap::from_headers(head.parts.headers.clone());
        let mut extensions = head.parts.extensions.clone();
        if let Some(authority) = super::builder::received_authority(head.parts) {
            extensions.insert(authority);
        }
        let mut request = Request::from_parts(metadata, extensions, ());
        if let Some(deadline) = head.deadline {
            request.set_deadline(deadline);
        }
        let (metadata, extensions, ()) = self.0.call(request).await?.into_parts();
        head.parts.headers = metadata.into_headers();
        head.parts.extensions = extensions;
        Ok(())
    }
}

/// An [`Authenticate`], object-safe.
trait DynAuthenticate {
    fn check<'a>(
        &'a self,
        request: RequestHead<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Status>> + 'a>>;
}

impl<A: Authenticate> DynAuthenticate for A {
    fn check<'a>(
        &'a self,
        mut request: RequestHead<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Status>> + 'a>> {
        Box::pin(async move { self.authenticate(&mut request).await })
    }
}

/// A server's [`Authenticate`] check.
#[derive(Clone)]
pub(super) struct Check(Rc<dyn DynAuthenticate>);

impl fmt::Debug for Check {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Authenticate")
    }
}

/// Marks, in its head's extensions, a request that a server's check let
/// through, so the server at the far end of a bridge doesn't check it again.
#[derive(Debug, Clone, Copy)]
pub(super) struct Authenticated;

impl Check {
    pub(super) fn new(check: impl Authenticate) -> Self {
        Check(Rc::new(check))
    }

    /// Runs the check on the call with `head`, whose request arrives on
    /// `stream`. `Err` is the status the call ends with: the check's, or that
    /// of what ended the wait first: its deadline, the client's reset, or
    /// `cancel`, once a shutdown's grace has passed.
    pub(super) async fn run<S: ServerStream>(
        &self,
        head: &mut Parts,
        stream: &mut S,
        deadline: Option<Instant>,
        cancel: &Watch,
        (panics, slot): (HandlerPanics, &PanicSlot),
    ) -> Result<(), Status> {
        let mut panicked = None;
        let checked = {
            let request = RequestHead {
                parts: head,
                deadline,
            };
            // Made on the first poll, so a panic while making it is caught
            // too.
            let mut check = pin!(async { self.0.check(request).await });
            let mut expired = pin!(deadline.map(rt::sleep_until));
            poll_fn(|cx| {
                if cancel.poll_fired(cx).is_ready() {
                    return Poll::Ready(Err(Status::cancelled(SHUTDOWN_CANCELLED)));
                }
                if stream.poll_reset(cx).is_ready() {
                    return Poll::Ready(Err(Status::cancelled("the client reset the call")));
                }
                let expired = expired.as_mut().as_pin_mut();
                if expired.is_some_and(|expired| expired.poll(cx).is_ready()) {
                    return Poll::Ready(Err(Status::deadline_exceeded("deadline exceeded")));
                }
                match catch_unwind(AssertUnwindSafe(|| check.as_mut().poll(cx))) {
                    Ok(checked) => checked,
                    Err(payload) => {
                        panicked = Some(payload);
                        Poll::Ready(Err(Status::unknown(HANDLER_PANICKED)))
                    }
                }
            })
            .await
        };
        if let Some(payload) = panicked {
            // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
            tracing::error!(
                method = head.uri.path(),
                panic = panic_message(payload.as_ref()),
                "an Authenticate check panicked; the call ended UNKNOWN",
            );
            if panics == HandlerPanics::Propagate {
                slot.put(payload);
            }
        }
        checked?;
        head.extensions.insert(Authenticated);
        Ok(())
    }
}
