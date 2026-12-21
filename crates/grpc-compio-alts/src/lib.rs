//! ALTS (Application Layer Transport Security) for grpc-compio: the
//! transport security Google Cloud uses between its workloads, as gRPC
//! implements it. [`AltsClient`] secures a channel's connections and
//! [`AltsServer`] a server's; handlers read the peer's identity from the
//! request's [`AltsContext`].
//!
//! ```no_run
//! use grpc_compio::client::Endpoint;
//! use grpc_compio::server::Server;
//! use grpc_compio_alts::{AltsClient, AltsContext, AltsServer};
//!
//! # fn run() -> Result<(), grpc_compio::transport::Error> {
//! // Client: only a backend running as this service account.
//! let alts = AltsClient::new().target_service_account("backend@my-project.iam.gserviceaccount.com");
//! let channel = Endpoint::from_static("http://backend.internal:50051")
//!     .handshaker_with(move || alts.clone())?
//!     .connect_lazy();
//!
//! // Server: handlers see who called.
//! let server = Server::builder().handshaker_with(AltsServer::new)?;
//! fn caller(request: &grpc_compio::Request<()>) -> Option<&str> {
//!     AltsContext::from_request(request).map(AltsContext::peer_service_account)
//! }
//! # drop((channel, server));
//! # Ok(())
//! # }
//! ```
//!
//! An ALTS connection is secured in two steps:
//!
//! 1. **Handshake.** Each side asks its ALTS handshaker service (on Google
//!    Cloud, the metadata server at `metadata.google.internal:8080`) to run
//!    the handshake for it, over the `grpc.gcp.HandshakerService/DoHandshake`
//!    stream, and relays the handshake messages to the peer. The service
//!    returns the shared key and both sides' identities (service accounts).
//!    Off Google Cloud (see [`is_running_on_google_cloud`]), ALTS works
//!    only with a handshaker service named with
//!    `handshaker_service_address`, as in gRPC C++.
//! 2. **Record protocol.** Every byte after the handshake goes in frames
//!    sealed with AES-128-GCM under that key (`ALTSRP_GCM_AES128_REKEY`, or
//!    `ALTSRP_GCM_AES128`, whichever the service picks).
//!
//! The connection's [`AuthInfo`](grpc_compio::credentials::AuthInfo) is
//! [`ALTS`](grpc_compio::credentials::AuthInfo::ALTS), privacy and
//! integrity, so call credentials that need transport security are sent
//! over it.
//!
//! The code is our own, written from the ALTS protocol as gRPC C++ behaves
//! and the `grpc.gcp` protos; the record protocol's test vectors come from
//! an independent implementation (`scripts/alts-vectors`).

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod client;
mod context;
mod error;
mod handshake;
mod handshaker_client;
mod handshaker_service;
mod io;
pub mod pb;
mod record;
mod secure;
mod server;

pub use self::client::AltsClient;
pub use self::context::AltsContext;
pub use self::error::AltsError;
pub use self::handshaker_service::is_running_on_google_cloud;
pub use self::server::AltsServer;

#[cfg(test)]
#[path = "../tests/support/fake_handshaker.rs"]
mod fake_handshaker;
