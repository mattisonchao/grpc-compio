//! xDS for grpc-compio.
//!
//! - [`bootstrap`]: the bootstrap configuration (gRFC A27, A47).
//! - [`client`]: the xDS client, which watches resources over ADS.
//! - [`resource`]: LDS, RDS, CDS and EDS resources, validated into our own
//!   types.
//!
//! The client runs on one core and is `!Send`, like the rest of
//! grpc-compio's per-core types.

pub mod bootstrap;
pub mod client;
pub mod resource;

mod pb;
#[cfg(test)]
mod testing;
