//! Faults for simulated tests: a call or a message fails with a status,
//! waits, stalls or has its stream reset; a connection is closed, delayed,
//! stalled or told to GOAWAY; a dial, an accept, a read, a write or a TLS
//! handshake fails; a timer is late; a pick, an attempt or an xDS update
//! fails. Rules pick the faults, for the rest of one simulation.
//!
//! The faults happen at named sites in grpc-compio's client and server:
//!
//! | Site | Where | Faults |
//! |---|---|---|
//! | [`Site::ClientCall`] `grpc.client.call` | A call starts, before it picks a connection: an injected status means the call never reached a server | `Status`, `Delay`, `Stall` |
//! | [`Site::ClientMessage`] `grpc.client.message` | Before each request message the client sends | `Status`, `Delay` |
//! | [`Site::ServerCall`] `grpc.server.call` | A call arrives, before its handler | `Status`, `Delay`, `Reset`, `Stall` |
//! | [`Site::ServerMessage`] `grpc.server.message` | Each request message the handler reads | `Status`, `Reset` |
//! | [`Site::ServerConnection`] `grpc.server.connection` | A connection is accepted, before HTTP/2: `Reset` closes it | `Delay`, `Reset`, `Stall`, `GoAway` |
//! | [`Site::ClientConnect`] `grpc.client.connect` | The client dials an address (TCP or QUIC) | `Io`, `Delay`, `Stall` |
//! | [`Site::ServerAccept`] `grpc.server.accept` | A listener accepts the next connection: an `Io` error leaves it waiting | `Io` |
//! | [`Site::Read`] `grpc.transport.read` | A read from a TCP or Unix socket, once bytes or the end are there | `Io`, `Short` |
//! | [`Site::Write`] `grpc.transport.write` | A write to a TCP or Unix socket | `Io`, `Short` |
//! | [`Site::Timer`] `grpc.timer` | A timer starts (`rt::sleep`, `sleep_until`, `timeout`, `timeout_at`): `Delay` makes it late | `Delay` |
//! | [`Site::TlsHandshake`] `grpc.tls.handshake` | A TLS handshake starts, on the client or the server | `Io`, `Delay`, `Stall` |
//! | [`Site::ClientStream`] `grpc.client.stream` | A call's response head arrives (HTTP/2 or HTTP/3): `Reset` as from the server, `GoAway` as a GOAWAY | `Reset`, `GoAway` |
//! | [`Site::ClientPick`] `grpc.client.pick` | The load balancer picks for a call: a fail-fast call fails, a wait-for-ready one queues | `Status` |
//! | [`Site::ClientAttempt`] `grpc.client.attempt` | A retry or hedged attempt starts, before its stream opens | `Status`, `Delay` |
//! | [`Site::XdsUpdate`] `grpc.xds.update` | An xDS client gets an update: `Status` rejects its resources (a NACK) | `Status` |
//! | [`Site::ServerShutdown`] `grpc.server.shutdown` | An HTTP/2 connection starts draining: `Reset` closes it at once instead | `Reset` |
//!
//! A site is also found by its name: `"grpc.server.call".parse::<Site>()`.
//!
//! ```
//! use grpc_compio::client::Grpc;
//! use grpc_compio::codec::ProstCodec;
//! use grpc_compio::rt::sim::Cluster;
//! use grpc_compio::rt::sim::fault::{self, Fault, Rule, Site};
//! use grpc_compio::server::Server;
//! use grpc_compio::{Code, Request, Status, rt};
//! # use grpc_compio::server::{Call, NamedService, Service};
//! # struct Kv;
//! # impl NamedService for Kv { const NAME: &'static str = "kv.Kv"; }
//! # impl Service for Kv {
//! #     async fn call(&self, call: Call) -> Status {
//! #         grpc_compio::server::Grpc::new(ProstCodec::<(), ()>::default())
//! #             .unary(call, |_: Request<()>| async { Ok(grpc_compio::Response::new(())) })
//! #             .await
//! #     }
//! # }
//!
//! # fn main() {
//! rt::test(|| async {
//!     let cluster = Cluster::builder()
//!         .nodes(1)
//!         .start(|_| async { Server::builder().add_service(Kv) })
//!         .await
//!         .unwrap();
//!     // The second Put a server receives fails UNAVAILABLE, once.
//!     let rule = Rule::new(Site::ServerCall, Fault::Status(Status::unavailable("injected")))
//!         .method("/kv.Kv/Put")
//!         .after(1)
//!         .times(1);
//!     fault::inject(rule).unwrap();
//!
//!     let client = Grpc::new(cluster[0].channel());
//!     let put = || client.unary(Request::new(()), "/kv.Kv/Put", ProstCodec::<(), ()>::default());
//!     assert!(put().await.is_ok());
//!     assert_eq!(put().await.unwrap_err().code(), Code::Unavailable);
//!     assert!(put().await.is_ok());
//! });
//! # }
//! ```
//!
//! Each site reads its rules through compio-sim's `buggify` failpoint of
//! the same name, so a site draws no randomness until a rule for it exists,
//! the trace records the rules, and a rule whose site the run never reaches
//! fails the run, as a forced failpoint does (`compio_sim::buggify::allow_unreached`
//! turns that off). A rule's probability is drawn from the seed.

mod hooks;
mod registry;
mod rule;

pub use self::hooks::hit;
#[allow(
    unused_imports,
    reason = "each hook is used by the client or the server"
)]
pub(crate) use self::hooks::{Act, MessageFaults};
pub(crate) use self::hooks::{IoAct, io, io_step, timer_delay};
#[allow(
    unused_imports,
    reason = "each hook is used by the client or the server"
)]
pub(crate) use self::hooks::{
    client_call, client_messages, server_call, server_connection, server_messages,
};
pub use self::registry::{SiteStats, chaos, chaos_on, clear, inject, remove, stats};
pub use self::rule::{Fault, FaultError, Rule, RuleId, Site};
