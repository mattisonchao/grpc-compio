//! The server side of gRPC: the [`Server`] builder and its [`Router`], the
//! [`Listener`]s it serves on, load limits ([`LoadShed`]),
//! serving on every slot ([`Slots`]), and the
//! traits generated services implement.
//!
//! `grpc-compio-build` generates a `FooServer<T>` that implements
//! [`Service`] and [`NamedService`] by calling [`Grpc`]. Handlers run on the
//! slot that accepted the connection and need no `Send`.
//!
//! tonic has the server builder at `transport::Server`; here it is
//! [`Server`], in this module.

#[doc(hidden)]
pub mod __internal;
pub(crate) mod adapter;
pub(crate) mod authenticate;
mod bridge;
pub(crate) mod builder;
mod call;
mod caller_gone;
mod commands;
mod conn;
mod driver;
mod ended;
pub(crate) mod gate;
mod grpc;
pub(crate) mod head;
#[cfg(feature = "http1")]
mod http1;
pub(crate) mod http2;
#[cfg(feature = "http3")]
mod http3;
// hyper over our runtime, for the servers built on it.
#[cfg(feature = "client")]
pub(crate) mod forward;
#[cfg(feature = "http1")]
mod http_server;
#[cfg(feature = "http1")]
pub(crate) mod hyper_rt;
pub(crate) mod incoming;
mod lanes;
mod linger;
pub(crate) mod listen_defaults;
pub(crate) mod listener;
pub(crate) mod load;
mod owner;
mod ping_watch;
pub(crate) mod redirect;
// Moves a call's stream between slots for transports whose streams aren't
// `Send` (HTTP/3).
mod call_handle;
#[cfg_attr(not(any(feature = "http1", feature = "http3")), allow(dead_code))]
pub(crate) mod relay;
mod request_settings;
mod requests;
mod responses;
mod routes;
#[cfg(test)]
mod server_tests;
mod service_call;
mod shutdown;
mod slots;
mod steering;
mod stop;
pub(crate) mod stream;
#[cfg(unix)]
mod unix;

use std::future::Future;

use bytes::Bytes;
use http::HeaderMap;

pub use self::adapter::{Adapt, BodyTranslator, HttpAdapter};
pub use self::authenticate::{Authenticate, RequestHead};
pub use self::bridge::ServerBridge;
pub use self::builder::{HandlerPanics, Router, Server};
pub(crate) use self::call::{CallState, Drive, Outcome, drive, trailers_only};
pub use self::caller_gone::CallerGone;
pub(crate) use self::caller_gone::Shield;
#[cfg(feature = "client")]
pub use self::forward::RemoteCalls;
pub(crate) use self::gate::CallFilter;
pub use self::gate::{IncomingCall, IncomingConnection};
pub use self::grpc::Grpc;
#[cfg(feature = "http1")]
pub use self::http_server::{HttpBody, HttpBodyError, HttpRequestExt, HttpServer, HttpService};
pub use self::incoming::{Accepted, ExternalAcceptor, HandOverError};
pub use self::listener::{Listener, ListenerOptions};
pub use self::load::LoadShed;
pub use self::request_settings::RequestSettings;
pub use self::requests::Requests;
pub use self::responses::Responses;
pub use self::routes::{Routes, RoutesBuilder};
pub use self::service_call::Call;
pub use self::slots::{
    Bridged, Cpus, FarSlots, IntoMailbox, IntoServer, MailError, MailErrorKind, Mailbox,
    MailboxRef, Slot, SlotBridge, SlotContext, SlotHandle, SlotStats, Slots, SlotsHandle,
    SlotsObserver, SlotsStats,
};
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
/// future it returns runs on the slot that accepted the call. The future is
/// dropped if the call ends first: the client resets it, its deadline
/// passes, or a read or send fails; a shielded service's runs on instead
/// ([`is_shielded`](Service::is_shielded)).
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

    /// Whether `method` (`/package.Service/Method`) is safe to repeat: a
    /// call to it that arrives in HTTP/3 0-RTT early data, which an
    /// attacker can replay, runs at once. A call to any other method waits
    /// for the handshake to complete, which a replay never does. Generated
    /// services answer from the proto's `idempotency_level`
    /// (`NO_SIDE_EFFECTS` or `IDEMPOTENT`); `false` by default.
    fn is_idempotent(&self, method: &str) -> bool {
        let _ = method;
        false
    }

    /// How the service reads its request messages: its size limit and the
    /// encodings it accepts. The server checks a call's first message with
    /// it when a router reads that message to route the call
    /// ([`Route::ReadMessage`](crate::routing::Route::ReadMessage)), so
    /// the call fails there as its handler would fail it. Generated
    /// services answer with their `max_decoding_message_size` and
    /// `accept_compressed` options; the default is
    /// [`RequestSettings::default`], which matches [`Grpc::new`].
    fn request_settings(&self) -> RequestSettings {
        RequestSettings::default()
    }

    /// Whether the service's handlers are shielded from the end of their
    /// call: they run on, to their end, after the client is gone (it reset
    /// the call, or its connection broke) or the call's deadline passed,
    /// instead of being dropped where they wait. The client sees the call
    /// end as it would otherwise; the handler's reads and sends fail
    /// `Cancelled` from then on, and its [`CallerGone`] tells it. Such a
    /// handler still counts against the server's limits of concurrent calls
    /// until it ends, and a shutdown waits for it, then cancels it once its
    /// grace has passed. Generated services answer with their `shielded()`
    /// option; `false` by default.
    fn is_shielded(&self) -> bool {
        false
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

/// The calls a service gets, boxed so services of different types can share
/// a router.
pub(crate) trait DynService {
    fn call<'a>(&'a self, call: Call) -> std::pin::Pin<Box<dyn Future<Output = Status> + 'a>>;
    fn call_type(&self, method: &str) -> Option<CallType>;
    #[cfg(feature = "http3")]
    fn is_idempotent(&self, method: &str) -> bool;
    fn request_settings(&self) -> RequestSettings;
    fn is_shielded(&self) -> bool;
}
