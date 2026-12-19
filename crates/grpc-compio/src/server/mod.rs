//! The server side of gRPC: the [`Server`] builder and its [`Router`], the
//! [`Listener`]s it serves on, connection and load limits ([`LoadShed`],
//! [`ConnectionGate`]), serving on every core (`serve_per_core`), and the
//! traits generated services implement.
//!
//! `grpc-compio-build` generates a `FooServer<T>` that implements
//! [`Service`] and [`NamedService`] by calling [`Grpc`]. Handlers run on the
//! core that accepted the connection and need no `Send`.
//!
//! tonic's paths name the same types: `transport::Server` and
//! `transport::server::Router`.

pub(crate) mod builder;
mod call;
mod commands;
mod conn;
mod driver;
pub(crate) mod gate;
mod grpc;
pub(crate) mod head;
pub(crate) mod http2;
#[cfg(all(feature = "http3", not(grpc_compio_sim)))]
mod http3;
pub(crate) mod incoming;
mod linger;
pub(crate) mod listener;
pub(crate) mod load;
mod owner;
#[cfg(not(grpc_compio_sim))]
pub(crate) mod per_core;
mod ping_watch;
pub(crate) mod redirect;
// Moves a call's stream between cores for transports whose streams aren't
// `Send` (HTTP/3).
#[cfg_attr(not(all(feature = "http3", not(grpc_compio_sim))), allow(dead_code))]
pub(crate) mod relay;
mod shutdown;
pub(crate) mod stream;
#[cfg(unix)]
mod unix;

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Instant;

use bytes::Bytes;
use http::{Extensions, HeaderMap, request};

pub use self::builder::{HandlerPanics, Router, Server};
pub(crate) use self::call::{CallState, Outcome, drive, trailers_only};
pub use self::gate::{
    Admission, CallFilter, ConnectionGate, Drain, IncomingCall, IncomingConnection,
};
pub use self::grpc::Grpc;
pub use self::incoming::{Accepted, ExternalAcceptor, HandOverError};
pub use self::listener::{Listener, ListenerOptions};
pub use self::load::LoadShed;
#[cfg(not(grpc_compio_sim))]
pub use self::per_core::{PerCoreServer, serve_per_core, serve_per_core_with};
use self::stream::ServerStream;
use crate::Status;
use crate::codec::{CompressionEncoding, ToSend};
use crate::service::CallType;

/// A service with a gRPC name, as generated code gives it: `package.Service`.
///
/// The router sends a call for `/package.Service/Method` to the service
/// whose `NAME` is `package.Service`.
pub trait NamedService {
    /// The full name of the service, such as `helloworld.Greeter`.
    const NAME: &'static str;
}

/// A gRPC service: something that serves the calls the router hands it.
///
/// Generated `FooServer<T>` types implement this; it isn't `Send`, and the
/// future it returns runs on the core that accepted the call. The future is
/// dropped if the call ends first: the client resets it, its deadline
/// passes, or a read or send fails.
pub trait Service: 'static {
    /// Serves `call` and returns the status it ends with.
    fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a;

    /// The kind of `method` (`/package.Service/Method`), if the service
    /// knows it. Generated services do; a [`CallObserver`] sees it.
    ///
    /// [`CallObserver`]: crate::service::CallObserver
    fn call_type(&self, method: &str) -> Option<CallType> {
        let _ = method;
        None
    }
}

/// One call, as the router hands it to a [`Service`]: the request head, and
/// the handles for reading and sending messages.
pub struct Call {
    head: request::Parts,
    deadline: Option<Instant>,
    call_type: Option<CallType>,
    /// The request messages.
    pub requests: Requests,
    /// The response messages.
    pub responses: Responses,
}

impl std::fmt::Debug for Call {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Call")
            .field("method", &self.method())
            .field("deadline", &self.deadline)
            .finish()
    }
}

impl Call {
    pub(crate) fn new(
        head: request::Parts,
        deadline: Option<Instant>,
        call_type: Option<CallType>,
        state: Rc<dyn CallHandle>,
    ) -> Self {
        Call {
            head,
            deadline,
            call_type,
            requests: Requests {
                call: state.clone(),
            },
            responses: Responses { call: state },
        }
    }

    /// The path the call names: `/package.Service/Method`.
    pub fn method(&self) -> &str {
        self.head.uri.path()
    }

    /// The authority the client named: HTTP/2's or HTTP/3's `:authority`, or
    /// the `host` header when the request has none, as grpc-go reads it.
    pub fn authority(&self) -> Option<&str> {
        match self.head.uri.authority() {
            Some(authority) => Some(authority.as_str()),
            None => self
                .head
                .headers
                .get(http::header::HOST)
                .and_then(|host| host.to_str().ok()),
        }
    }

    /// The request URI, as the server read it from the pseudo-headers.
    pub fn uri(&self) -> &http::Uri {
        &self.head.uri
    }

    /// The path with its query, if it has one: `:path` as the client sent
    /// it. [`method`](Self::method) drops the query.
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
    /// [`CallHook`](crate::service::CallHook).
    pub fn hook(&mut self, hook: impl crate::service::CallHook) {
        self.requests.call.add_hook(Box::new(hook));
    }

    /// The call's deadline, if the client set one (capped by the server's
    /// timeout).
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// The client's address, when the transport has one.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.head
            .extensions
            .get::<crate::request::ConnectInfo>()
            .and_then(|i| i.remote)
    }

    /// How the call's connection is secured: as
    /// [`Request::auth_info`](crate::Request::auth_info).
    pub fn auth_info(&self) -> Option<crate::credentials::AuthInfo> {
        self.head
            .extensions
            .get::<crate::request::ConnectInfo>()
            .map(|i| i.auth)
    }

    /// The client's certificate chain, leaf first, on a server with TLS: as
    /// [`Request::peer_certs`](crate::Request::peer_certs).
    #[cfg(feature = "tls")]
    pub fn peer_certs(
        &self,
    ) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        self.head
            .extensions
            .get::<crate::request::PeerCertificates>()
            .map(|certs| certs.0.clone())
    }

    /// The request extensions, which the handler's `Request` carries. A
    /// service that wraps another can put per-call state here for the
    /// handler to find.
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.head.extensions
    }

    /// Takes the request headers and extensions, leaving them empty.
    pub fn take_parts(&mut self) -> (HeaderMap, Extensions) {
        (
            std::mem::take(&mut self.head.headers),
            std::mem::take(&mut self.head.extensions),
        )
    }

    /// Puts back request headers and extensions, as an interceptor left
    /// them.
    pub(crate) fn set_parts(&mut self, headers: HeaderMap, extensions: Extensions) {
        self.head.headers = headers;
        self.head.extensions = extensions;
    }
}

/// The calls a handle can make on a running call: object-safe, so `Call`
/// doesn't carry the transport type.
pub(crate) trait CallHandle {
    fn buffered(&self) -> usize;
    fn is_end_stream(&self) -> bool;
    fn poll_next(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Option<Bytes>, Status>>;
    fn poll_send(
        &self,
        cx: &mut std::task::Context<'_>,
        message: &mut Option<ToSend>,
    ) -> std::task::Poll<Result<(), Status>>;
    fn fail(&self, status: Status) -> Status;
    fn request_headers(&self);
    fn set_initial_metadata(&self, metadata: HeaderMap);
    fn set_max_message_len(&self, len: usize);
    fn set_encoding(&self, encoding: Option<CompressionEncoding>);
    fn last_compressed(&self) -> bool;
    fn add_hook(&self, hook: Box<dyn crate::service::CallHook>);
}

impl<S: ServerStream> CallHandle for RefCell<CallState<S>> {
    fn buffered(&self) -> usize {
        self.borrow().buffered()
    }

    fn is_end_stream(&self) -> bool {
        self.borrow().is_end_stream()
    }

    fn poll_next(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Option<Bytes>, Status>> {
        self.borrow_mut().poll_next(cx)
    }

    fn poll_send(
        &self,
        cx: &mut std::task::Context<'_>,
        message: &mut Option<ToSend>,
    ) -> std::task::Poll<Result<(), Status>> {
        self.borrow_mut().poll_send(cx, message)
    }

    fn request_headers(&self) {
        self.borrow_mut().request_headers();
    }

    fn fail(&self, status: Status) -> Status {
        self.borrow_mut().fail(status)
    }

    fn set_initial_metadata(&self, metadata: HeaderMap) {
        self.borrow_mut().set_initial_metadata(metadata);
    }

    fn set_max_message_len(&self, len: usize) {
        self.borrow_mut().set_max_message_len(len);
    }

    fn set_encoding(&self, encoding: Option<CompressionEncoding>) {
        self.borrow_mut().set_encoding(encoding);
    }

    fn last_compressed(&self) -> bool {
        self.borrow().last_compressed()
    }

    fn add_hook(&self, hook: Box<dyn crate::service::CallHook>) {
        self.borrow_mut().add_hook(hook);
    }
}

/// The request messages of a call.
pub struct Requests {
    call: Rc<dyn CallHandle>,
}

impl std::fmt::Debug for Requests {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Requests")
    }
}

impl Requests {
    /// The next request message, or `None` once the client has sent them
    /// all.
    ///
    /// An error ends the call with its status: a message over the size
    /// limit, a compressed one that the call has no encoding for (see
    /// [`set_encoding`](Requests::set_encoding)) or that doesn't
    /// decompress, or one cut short by the end of the request.
    pub async fn next(&mut self) -> Result<Option<Bytes>, Status> {
        poll_fn(|cx| self.call.poll_next(cx)).await
    }

    /// The one message of a call to a method that isn't client streaming.
    /// Like grpc-go, it waits for the end of the request and fails with
    /// `Internal` when there are no messages or more than one.
    pub async fn single(&mut self) -> Result<Bytes, Status> {
        self.single_with(Ok).await
    }

    /// As [`single`](Requests::single), with `decode` run on the message as
    /// soon as it arrives: a message that fails to decode ends the call at
    /// once, without waiting for the end of the request (as other gRPC
    /// servers do).
    pub(crate) async fn single_with<T>(
        &mut self,
        decode: impl FnOnce(Bytes) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let Some(message) = self.next().await? else {
            return Err(self.call.fail(Status::internal(
                "no request message, where the method takes one",
            )));
        };
        let message = decode(message).map_err(|status| self.call.fail(status))?;
        match self.next().await? {
            None => Ok(message),
            Some(_) => Err(self.call.fail(Status::internal(
                "more than one request message, where the method takes one",
            ))),
        }
    }

    /// Sets the largest request message accepted, before the first read. A
    /// compressed message is held to it once decompressed too.
    pub fn set_max_message_size(&mut self, len: usize) {
        self.call.set_max_message_len(len);
    }

    /// Sets the encoding of the compressed request messages, from the
    /// call's `grpc-encoding`, before the first read. With none (the
    /// default), a compressed message fails with `Internal`. Uncompressed
    /// messages are taken either way.
    pub fn set_encoding(&mut self, encoding: Option<CompressionEncoding>) {
        self.call.set_encoding(encoding);
    }

    /// Whether the last message [`next`](Requests::next) (or
    /// [`single`](Requests::single)) gave arrived compressed, with the
    /// compressed flag set, before it was decompressed. For servers that
    /// must check how a client sent a message, as gRPC's compression
    /// interop cases do.
    pub fn last_message_compressed(&self) -> bool {
        self.call.last_compressed()
    }
}

/// The response messages of a call.
pub struct Responses {
    call: Rc<dyn CallHandle>,
}

impl std::fmt::Debug for Responses {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Responses")
    }
}

impl Responses {
    /// Sends the response headers (with the metadata set so far) now,
    /// instead of with the first message. Streaming responses do this as
    /// soon as the handler returns, so the client sees the headers even
    /// before the first message.
    pub fn send_headers(&mut self) {
        self.call.request_headers();
    }

    /// Sets the metadata sent in the response headers. Takes effect only
    /// before the headers go out (or, with no message, in the Trailers-Only
    /// response).
    pub fn set_metadata(&mut self, metadata: HeaderMap) {
        self.call.set_initial_metadata(metadata);
    }

    /// Sends `message` (encoded, without its prefix). It is queued with the
    /// call's other unsent messages, which go out together as the
    /// transport has room, and before the call's status; this waits while
    /// about 32 KiB is queued.
    pub async fn send(&mut self, message: Bytes) -> Result<(), Status> {
        self.send_message(ToSend::Plain(message)).await
    }

    /// Sends `message`, already compressed with the encoding that the
    /// response metadata names in `grpc-encoding`, with the compressed flag.
    pub async fn send_compressed(&mut self, message: Bytes) -> Result<(), Status> {
        self.send_message(ToSend::Compressed(message)).await
    }

    /// Sends `message`, compressed with `encoding` as it is queued, so the
    /// call's observer sees its plain bytes.
    pub(crate) async fn send_compressing(
        &mut self,
        message: Bytes,
        encoding: CompressionEncoding,
    ) -> Result<(), Status> {
        self.send_message(ToSend::Compress(message, encoding)).await
    }

    async fn send_message(&mut self, message: ToSend) -> Result<(), Status> {
        let mut message = Some(message);
        poll_fn(|cx| self.call.poll_send(cx, &mut message)).await
    }
}

impl Requests {
    /// Turns the request messages into a stream of decoded messages, for a
    /// client-streaming or bidirectional method.
    pub fn into_streaming<T>(
        self,
        decoder: impl crate::codec::Decoder<Item = T, Error = Status> + 'static,
    ) -> crate::codec::Streaming<T> {
        crate::codec::Streaming::new(Box::new(ServerSource(self.call)), decoder)
    }
}

/// The server side of a call, as a source of request messages.
struct ServerSource(Rc<dyn CallHandle>);

impl crate::codec::MessageSource for ServerSource {
    fn poll_message(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Option<Bytes>, Status>> {
        self.0.poll_next(cx)
    }

    fn buffered(&self) -> usize {
        self.0.buffered()
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }
}

impl Requests {
    /// Another handle to the same call's request messages.
    pub(crate) fn handle(&self) -> Requests {
        Requests {
            call: self.call.clone(),
        }
    }
}

/// The calls a service gets, boxed so services of different types can share
/// a router.
pub(crate) trait DynService {
    fn call<'a>(&'a self, call: Call) -> std::pin::Pin<Box<dyn Future<Output = Status> + 'a>>;
    fn call_type(&self, method: &str) -> Option<CallType>;
}

impl<S: Service> DynService for S {
    fn call<'a>(&'a self, call: Call) -> std::pin::Pin<Box<dyn Future<Output = Status> + 'a>> {
        Box::pin(Service::call(self, call))
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        Service::call_type(self, method)
    }
}
