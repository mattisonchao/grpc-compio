//! Serving and calling gRPC over a network: the server and its listener.
//!
//! Paths match tonic's (`grpc_compio::transport::Server`), so porting a tonic
//! service mostly means changing imports.

#[cfg(feature = "server")]
mod commands;
#[cfg(feature = "server")]
mod conn;
#[cfg(feature = "server")]
mod driver;
mod error;
#[cfg(feature = "server")]
pub(crate) mod http2;
#[cfg(all(feature = "http3", not(grpc_compio_sim)))]
pub(crate) mod http3;
#[cfg(all(feature = "client", feature = "server"))]
pub(crate) mod in_process;
pub(crate) mod io;
#[cfg(feature = "server")]
mod listener;
#[cfg(feature = "server")]
mod owner;
#[cfg(all(feature = "server", not(grpc_compio_sim)))]
mod per_core;
#[cfg(feature = "server")]
mod server;
#[cfg(feature = "server")]
mod shutdown;
#[cfg(feature = "server")]
pub(crate) mod stream;
#[cfg(feature = "tls")]
pub(crate) mod tls;
#[cfg(all(unix, feature = "server"))]
mod unix;

pub use error::Error;
#[cfg(feature = "server")]
pub use listener::{Listener, ListenerOptions};
#[cfg(all(feature = "server", not(grpc_compio_sim)))]
pub use per_core::{CoreIndex, PerCoreServer, serve_per_core};
/// A DER-encoded X.509 certificate, as [`Request::peer_certs`](crate::Request::peer_certs)
/// returns them.
#[cfg(feature = "tls")]
pub use rustls::pki_types::CertificateDer;
#[cfg(feature = "server")]
pub use server::{Router, Server};
#[cfg(all(feature = "tls", feature = "client"))]
pub use tls::ClientTlsConfig;
#[cfg(all(feature = "tls", feature = "server"))]
pub use tls::ServerTlsConfig;
#[cfg(feature = "tls")]
pub use tls::{Certificate, Identity};
