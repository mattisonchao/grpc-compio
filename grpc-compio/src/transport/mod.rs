//! Serving and calling gRPC over a network: the server and its listener.
//!
//! Paths match tonic's (`grpc_compio::transport::Server`), so porting a tonic
//! service mostly means changing imports.

mod conn;
mod error;
pub(crate) mod http2;
#[cfg(all(feature = "http3", not(grpc_compio_sim)))]
pub(crate) mod http3;
pub(crate) mod in_process;
pub(crate) mod io;
mod listener;
#[cfg_attr(not(test), allow(dead_code))]
mod owner;
#[cfg(not(grpc_compio_sim))]
mod per_core;
mod server;
mod shutdown;
pub(crate) mod stream;
#[cfg(feature = "tls")]
pub(crate) mod tls;
#[cfg(unix)]
mod unix;

pub use error::Error;
pub use listener::{Listener, ListenerOptions};
#[cfg(not(grpc_compio_sim))]
pub use per_core::{CoreIndex, PerCoreServer, serve_per_core};
/// A DER-encoded X.509 certificate, as [`Request::peer_certs`](crate::Request::peer_certs)
/// returns them.
#[cfg(feature = "tls")]
pub use rustls::pki_types::CertificateDer;
pub use server::{Router, Server};
#[cfg(feature = "tls")]
pub use tls::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};
