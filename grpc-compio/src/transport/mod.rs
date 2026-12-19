//! Serving and calling gRPC over a network: the server and its listener.
//!
//! Paths match tonic's (`grpc_compio::transport::Server`), so porting a tonic
//! service mostly means changing imports.

mod error;
pub(crate) mod http2;
pub(crate) mod io;
mod listener;
mod server;
mod shutdown;
pub(crate) mod stream;

pub use error::Error;
pub use listener::{Listener, ListenerOptions};
pub use server::{Router, Server};
