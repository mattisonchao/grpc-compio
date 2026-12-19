//! xDS for grpc-compio.
//!
//! - [`bootstrap`]: the bootstrap configuration (gRFC A27, A47).
//! - [`resource`]: LDS, RDS, CDS and EDS resources, validated into our own
//!   types.

pub mod bootstrap;
mod client;
pub mod resource;

mod pb;
