//! Serving and calling gRPC over a network: the server and its listener.
//!
//! Paths match tonic's (`grpc_compio::transport::Server`), so porting a tonic
//! service mostly means changing imports.

mod conn;
mod error;
pub(crate) mod http2;
pub(crate) mod io;
mod listener;
#[cfg(not(grpc_compio_sim))]
mod per_core;
mod server;
mod shutdown;
pub(crate) mod stream;
#[cfg(unix)]
mod unix;

pub use error::Error;
pub use listener::{Listener, ListenerOptions};
#[cfg(not(grpc_compio_sim))]
pub use per_core::{CoreIndex, PerCoreServer, serve_per_core};
pub use server::{Router, Server};
