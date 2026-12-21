//! A gRPC framework for the [compio] runtime.
//!
//! grpc-compio is built for compio's model: one runtime and one thread per
//! core. Handlers are plain `async fn` with no `Send` bound and run on the
//! core that accepted the call. The protocol comes from [`h2`], and the API is
//! similar to [tonic]'s, changed where the per-core model needs it. See
//! the README, and the guides in the repository's `skills/` folder.
//!
//! # Cargo features
//!
//! | Feature | Default | Enables |
//! |---|---|---|
//! | `client` | yes | [`client`]: channels, endpoints, load balancing, generated clients |
//! | `server` | yes | [`server`] and the server side of [`transport`]: the builder, listeners, serving on every core |
//! | `prost` | yes | The protobuf codec, on prost |
//! | `io-uring`, `polling` | yes | compio's drivers: io_uring on Linux, with polling where io_uring is unavailable |
//! | `tls` | no | TLS and mutual TLS on rustls (ring provider), with ALPN `h2` |
//! | `tls-aws-lc` | no | `tls` on rustls's aws-lc-rs provider: post-quantum key exchange (X25519MLKEM768) first, and FIPS with rustls's `fips` feature |
//! | `gzip`, `deflate`, `zstd` | no | Message compression |
//! | `http3` | no | gRPC over HTTP/3 (QUIC), with the TLS of `tls` |
//!
//! With only `client`, no server code is built, and with only `server`, no
//! client code; status, metadata, codecs, [`Request`] and [`Response`] build
//! with either:
//!
//! ```toml
//! grpc-compio = { version = "0.8", default-features = false, features = ["server", "prost", "io-uring", "polling"] }
//! ```
//!
//! # Tracing
//!
//! grpc-compio reports calls and connections with [`tracing`] spans and
//! events under the `grpc_compio` target. With no subscriber, or with their
//! level off, they cost a check per call: a disabled call span doesn't even
//! read the clock.
//!
//! | Span | Level | Fields |
//! |---|---|---|
//! | `grpc.server` | `INFO` | `otel.name`, `otel.kind`, `rpc.system`, `rpc.service`, `rpc.method`, `rpc.call_type`, `peer`, then `grpc.code`, `duration_us`, `otel.status_code`, `otel.status_description` |
//! | `grpc.client` | `INFO` | `otel.name`, `otel.kind`, `rpc.system`, `rpc.service`, `rpc.method`, `rpc.call_type`, `target`, `peer`, then `grpc.code`, `duration_us`, `retry_delay_us`, `otel.status_code`, `otel.status_description` |
//! | `grpc.client.attempt` | `INFO` | `otel.name`, `previous-rpc-attempts`, `transparent-retry`, then `peer`, `grpc.code`, `otel.status_code`, `otel.status_description` |
//! | `grpc.server.connection` | `DEBUG` | `peer`, `local` |
//! | `grpc.client.connection` | `DEBUG` | `target`, then `peer` |
//!
//! - **OpenTelemetry (gRFC A72).** Call and attempt spans carry A72's
//!   names in `otel.name` (`Sent.`, `Attempt.` and `Recv.` followed by
//!   `package.Service.Method`), `otel.kind` (`client`, `server`),
//!   `rpc.system = "grpc"` and, when the call doesn't end OK,
//!   `otel.status_code = "error"` with the status message in
//!   `otel.status_description`: `tracing-opentelemetry` reads these as the
//!   OpenTelemetry span's name, kind and status. Messages are `DEBUG`
//!   events, `Outbound message` and `Inbound message`, with `sequence-id`
//!   (from 0 each way), `message-size` and, for a compressed message,
//!   `message-size-compressed`: on the attempt span on the client, on the
//!   call span on the server. So a complete A72 trace needs `debug` for
//!   the `grpc_compio` target. A [`TracePropagator`](service::TracePropagator)
//!   (`grpc-compio-otel`'s `OtelPropagator`) carries the context across
//!   the wire: set it with
//!   [`Endpoint::trace_propagator`](client::Endpoint::trace_propagator) and
//!   [`Server::trace_propagator`](server::Server::trace_propagator).
//! - **Attempts.** Each attempt of a client call (the first, each retry,
//!   each hedge, each transparent retry) has a `grpc.client.attempt` span
//!   under the call's; its pick and connection events nest under it, with
//!   `Delayed LB pick complete` and `Delayed name resolution complete`
//!   (`DEBUG`) when it waited. (A72 puts the latter on the call span.)
//!   `retry_delay_us` is the time the call spent with no attempt in flight.
//!
//! - **Call spans.** One per call, on each side. `rpc.service` and
//!   `rpc.method` split the path `/package.Service/Method`;
//!   `rpc.call_type` is `unary`, `client_streaming`, `server_streaming`,
//!   `bidi_streaming`, or `unknown` (a server method its service doesn't
//!   describe). `peer` is the other side's socket address, when the
//!   transport has one; `target` is the endpoint URI the client dialed.
//!   When the call ends, `grpc.code` gets the final status code (as
//!   [`Code`]'s name, such as `DeadlineExceeded`) and `duration_us` the
//!   time the call took, in microseconds; on the server, from when its
//!   request head arrived, as its deadline and the `CallObserver` count.
//!   That includes calls that end at their deadline, are cancelled, or that
//!   the client resets (`Cancelled` on the server). A call that ends with an
//!   error also logs a `DEBUG` event `call failed` with `grpc.code` and
//!   `grpc.message`.
//! - **Nesting.** A server handler runs inside its call's span, so the
//!   handler's own events and spans nest under it, also when
//!   [core routing](crate::routing) runs the call on another core. A server
//!   call's span is a child of its connection's span (the accepting core's,
//!   for a handed call). On the client, [`Grpc`](client::Grpc) runs the
//!   call in its span until the response's head arrives; a response stream
//!   is read outside it, and the span closes when the call is dropped.
//! - **Connection events** (`DEBUG`, in the connection's span). Server:
//!   `connection accepted`, `TLS handshake done` or `TLS handshake failed`,
//!   `HTTP/2 handshake done` or `HTTP/2 handshake failed`,
//!   `sending GOAWAY` (`reason`), and `connection closed` (`reason`).
//!   Client: `connecting` and `connect attempt failed` (`address`),
//!   `connected`, the TLS and HTTP/2 handshake events,
//!   `received GOAWAY` (`reason`), `closing connection` (`reason`, when
//!   the channel closes it), `connection closed` (`reason`), and
//!   `connect failed` (`reason`).
//!
//! [compio]: https://github.com/compio-rs/compio
//! [`h2`]: https://github.com/hyperium/h2
//! [tonic]: https://github.com/hyperium/tonic

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

// The workspace denies `unsafe`; it is allowed in four modules only, each
// block with a `SAFETY` comment:
// - `metadata` (here): casts between the `#[repr(transparent)]` key and value
//   wrappers and `http`'s header types, and a header value made from bytes
//   already checked.
// - `codec::buffer`: `EncodeBuf` implements `bytes::BufMut`, an `unsafe`
//   trait, by forwarding to `BytesMut`.
// - `transport::http3::reuseport` (Linux, `http3`): `setsockopt` with a
//   pointer, to attach the `SO_REUSEPORT` steering program, an option neither
//   std nor socket2 has.
// - `rt::tcp_info` (Linux, compio-sim too): `getsockopt(TCP_INFO)` into a
//   `repr(C)` struct, for gRFC A80's TCP metrics; neither std, socket2,
//   rustix nor libc's struct has the fields A80 reads.
#[allow(unsafe_code)]
pub mod metadata;

// Shared: the client's name checks use its matchers; evaluating policies is
// the server's.
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub mod authz;
pub mod channelz;
#[cfg(feature = "client")]
pub mod client;
pub mod codec;
#[doc(hidden)]
pub mod codegen;
pub mod credentials;
// Entry points for the fuzz targets in `fuzz/`; never built otherwise.
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzzing;
pub mod metrics;
pub mod routing;
#[doc(hidden)]
pub mod rt;
#[cfg(feature = "server")]
pub mod server;
pub mod service;
pub mod transport;

mod connectivity;
mod extensions;
mod macros;
mod request;
mod response;
mod status;
#[cfg(test)]
mod test_support;
mod timeout;
mod trace;
mod util;

pub use connectivity::ConnectivityState;
pub use extensions::GrpcMethod;
pub use request::{
    CancellationHandle, IntoRequest, IntoStreamingRequest, PropagationOptions, Request,
};
pub use response::Response;
pub use status::{Code, ConnectError, Status, TimeoutExpired};

/// A boxed error, as used by tonic.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

// The `tls` and `tls-webpki-roots` features bring the root stores a client
// trusts servers with (the OS's, and Mozilla's bundled ones). Cargo features
// can't depend on two features at once, so a build without the client still
// links them; it reads neither. Named here, the dependencies are used in
// every build (`cargo::unused_dependencies` is denied workspace-wide).
#[cfg(all(feature = "tls", not(feature = "client")))]
use rustls_native_certs as _;
#[cfg(all(feature = "tls-webpki-roots", not(feature = "client")))]
use webpki_roots as _;
