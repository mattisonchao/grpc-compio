use std::future::Future;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Instant;

use http::{Extensions, HeaderMap, request};

use super::shutdown::Watch;
use super::stop::CallStop;
use super::{CallHandle, DynService, Requests, Responses, Service};
use crate::Status;
use crate::request::Connection;
use crate::service::CallType;

/// One call, as the router hands it to a [`Service`]: the request head, and
/// the handles for reading and sending messages.
pub struct Call {
    head: request::Parts,
    deadline: Option<Instant>,
    call_type: Option<CallType>,
    /// How the shutdown of the call's server ends its calls.
    stop: Rc<CallStop>,
    /// The request messages.
    pub requests: Requests,
    /// The response messages.
    pub responses: Responses,
}

impl std::fmt::Debug for Call {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Call")
            .field("path", &self.path())
            .field("deadline", &self.deadline)
            .finish()
    }
}

impl Call {
    pub(crate) fn new(
        head: request::Parts,
        deadline: Option<Instant>,
        call_type: Option<CallType>,
        stop: Rc<CallStop>,
        state: Rc<dyn CallHandle>,
    ) -> Self {
        Call {
            head,
            deadline,
            call_type,
            stop,
            requests: Requests {
                call: state.clone(),
            },
            responses: Responses {
                call: state,
                ended: false,
            },
        }
    }

    /// The path the call names: `/package.Service/Method`.
    pub fn path(&self) -> &str {
        self.head.uri.path()
    }

    /// The authority the client named: HTTP/2's or HTTP/3's `:authority`, or
    /// the `host` header when the request has none, as grpc-go reads it.
    pub fn authority(&self) -> Option<&str> {
        super::builder::authority_of(&self.head)
    }

    /// The request URI, as the server read it from the pseudo-headers.
    pub fn uri(&self) -> &http::Uri {
        &self.head.uri
    }

    /// The path with its query, if it has one: `:path` as the client sent
    /// it. [`path`](Self::path) drops the query.
    pub fn path_and_query(&self) -> &str {
        self.head
            .uri
            .path_and_query()
            .map_or_else(|| self.head.uri.path(), |p| p.as_str())
    }

    /// The request headers: the call's metadata, and gRPC's own.
    pub fn headers(&self) -> &HeaderMap {
        &self.head.headers
    }

    /// The request headers, to change before the call goes on: a
    /// [`Layer`](crate::service::Layer) changes what the service and its
    /// handler see.
    pub fn headers_mut(&mut self) -> &mut HeaderMap {
        &mut self.head.headers
    }

    /// The kind of method called, when the service knows it (generated
    /// services do; see [`Service::call_type`]).
    pub fn call_type(&self) -> Option<CallType> {
        self.call_type
    }

    /// Has `hook` see this call's messages, response headers and end from
    /// now on, after the hooks attached before it: see
    /// [`CallHook`](crate::service::CallHook). On a call that has ended
    /// already, only [`on_end`](crate::service::CallHook::on_end) runs, at
    /// once, with the call's status (a change has no effect then).
    pub fn hook(&mut self, hook: impl crate::service::CallHook) {
        self.requests.call.add_hook(Box::new(hook));
    }

    /// The call's deadline, if the client set one (capped by the server's
    /// timeout).
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// The server's own address on the call's connection, when the transport
    /// has one: as [`Request::local_addr`](crate::Request::local_addr).
    pub fn local_addr(&self) -> Option<SocketAddr> {
        Connection(&self.head.extensions).local_addr()
    }

    /// The client's address, when the transport has one.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        Connection(&self.head.extensions).remote_addr()
    }

    /// The credentials of the client process, on a Unix domain socket: as
    /// [`Request::peer_cred`](crate::Request::peer_cred).
    #[cfg(unix)]
    pub fn peer_cred(&self) -> Option<crate::transport::UCred> {
        Connection(&self.head.extensions).peer_cred()
    }

    /// How the call's connection is secured: as
    /// [`Request::auth_info`](crate::Request::auth_info).
    pub fn auth_info(&self) -> Option<crate::credentials::AuthInfo> {
        Connection(&self.head.extensions).auth_info()
    }

    /// The client's certificate chain, leaf first, on a server with TLS: as
    /// [`Request::peer_certs`](crate::Request::peer_certs).
    #[cfg(feature = "tls")]
    pub fn peer_certs(
        &self,
    ) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        Connection(&self.head.extensions).peer_certs()
    }

    /// The request extensions, which the handler's `Request` carries: the
    /// caller's identity, say, when an
    /// [`Authenticate`](super::Authenticate) check put it there.
    pub fn extensions(&self) -> &Extensions {
        &self.head.extensions
    }

    /// The request extensions, which the handler's `Request` carries. A
    /// service that wraps another can put per-call state here for the
    /// handler to find.
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.head.extensions
    }

    /// Takes the request headers and extensions, leaving them empty. The
    /// extensions also carry the call's [`authority`](Self::authority),
    /// so a [`Request`](crate::Request) built from them answers
    /// [`Request::authority`](crate::Request::authority).
    pub fn take_parts(&mut self) -> (HeaderMap, Extensions) {
        let mut extensions = std::mem::take(&mut self.head.extensions);
        if let Some(authority) = super::builder::received_authority(&self.head) {
            extensions.insert(authority);
        }
        (std::mem::take(&mut self.head.headers), extensions)
    }

    /// Puts back request headers and extensions, as an interceptor left
    /// them.
    pub(crate) fn set_parts(&mut self, headers: HeaderMap, extensions: Extensions) {
        self.head.headers = headers;
        self.head.extensions = extensions;
    }

    /// A watch fired once the graceful shutdown of the call's server has
    /// started.
    pub(crate) fn shutdown_started(&self) -> Watch {
        self.stop.watch_start()
    }
}

impl<S: Service> DynService for S {
    fn call<'a>(&'a self, call: Call) -> std::pin::Pin<Box<dyn Future<Output = Status> + 'a>> {
        Box::pin(Service::call(self, call))
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        Service::call_type(self, method)
    }

    #[cfg(feature = "http3")]
    fn is_idempotent(&self, method: &str) -> bool {
        Service::is_idempotent(self, method)
    }

    fn request_settings(&self) -> super::RequestSettings {
        Service::request_settings(self)
    }
}
