//! A service or channel wrapped by an interceptor.

use std::fmt;
use std::rc::Rc;

use super::Interceptor;
use crate::metadata::MetadataMap;
use crate::server::{Call, NamedService, Service};
use crate::{Request, Status};

/// A service (server side) or a channel (client side) whose calls go
/// through an [`Interceptor`] first, as tonic's `InterceptedService`.
///
/// On the server, wrap a service to serve:
///
/// ```
/// # use grpc_compio::server::{Call, NamedService, Service};
/// # use grpc_compio::service::InterceptedService;
/// # use grpc_compio::{Request, Status};
/// # struct Greeter;
/// # impl NamedService for Greeter { const NAME: &'static str = "helloworld.Greeter"; }
/// # impl Service for Greeter { async fn call(&self, _: Call) -> Status { Status::ok("") } }
/// fn check(request: Request<()>) -> Result<Request<()>, Status> {
///     match request.metadata().get("authorization") {
///         Some(_) => Ok(request),
///         None => Err(Status::unauthenticated("no token")),
///     }
/// }
///
/// let service = InterceptedService::new(Greeter, check);
/// # fn is_service(_: impl Service + NamedService) {}
/// # is_service(service);
/// ```
///
/// The interceptor runs inside the call: the call's deadline and the
/// client's reset cut it short as they do the handler.
pub struct InterceptedService<S, I> {
    inner: S,
    interceptor: Rc<I>,
}

impl<S, I> InterceptedService<S, I> {
    /// Wraps `inner` so its calls go through `interceptor` first.
    pub fn new(inner: S, interceptor: I) -> Self {
        InterceptedService {
            inner,
            interceptor: Rc::new(interceptor),
        }
    }

    /// The wrapped service or channel.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The interceptor.
    pub fn interceptor(&self) -> &I {
        &self.interceptor
    }
}

impl<S: Clone, I> Clone for InterceptedService<S, I> {
    fn clone(&self) -> Self {
        InterceptedService {
            inner: self.inner.clone(),
            interceptor: self.interceptor.clone(),
        }
    }
}

impl<S: fmt::Debug, I> fmt::Debug for InterceptedService<S, I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InterceptedService")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S: NamedService, I> NamedService for InterceptedService<S, I> {
    const NAME: &'static str = S::NAME;
}

impl<S: Service, I: Interceptor> Service for InterceptedService<S, I> {
    async fn call(&self, mut call: Call) -> Status {
        let (headers, extensions) = call.take_parts();
        let mut request = Request::from_parts(MetadataMap::from_headers(headers), extensions, ());
        if let Some(deadline) = call.deadline() {
            request.set_deadline(deadline);
        }
        let request = match self.interceptor.call(request).await {
            Ok(request) => request,
            Err(status) => return status,
        };
        let (metadata, extensions, ()) = request.into_parts();
        call.set_parts(metadata.into_headers(), extensions);
        self.inner.call(call).await
    }
}
