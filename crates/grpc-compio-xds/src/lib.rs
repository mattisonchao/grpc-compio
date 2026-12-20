//! xDS for grpc-compio.
//!
//! - [`admin`]: channelz and CSDS added to a server in one call.
//! - [`bootstrap`]: the bootstrap configuration (gRFC A27, A47).
//! - [`client`]: the xDS client, which watches resources over ADS.
//! - [`cluster_tree`]: the priority and locality tree of a cluster.
//! - [`config`]: a channel's complete xDS configuration, kept up to date.
//! - [`routing`]: routing calls by a configuration (the config selector).
//! - [`csds`]: the client status discovery service (gRFC A40).
//! - [`lb`]: the xDS load-balancing policies.
//! - [`lrs`]: load reporting to the management server.
//! - [`resolver`]: the `xds:` name resolver.
//! - [`session`]: stateful session cookies.
//! - [`resource`]: LDS, RDS, CDS and EDS resources, validated into our own
//!   types.
//!
//! The client runs on one core and is `!Send`, like the rest of
//! grpc-compio's per-core types.

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod admin;
pub mod bootstrap;
pub(crate) mod certs;
pub mod client;
pub mod cluster_tree;
pub mod config;
#[cfg(any(test, feature = "control-plane"))]
pub mod control_plane;
pub mod csds;
mod env;
// Entry points for the fuzz targets in `fuzz/`; never built otherwise.
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzzing;
pub(crate) mod gcp_authn;
pub mod lb;
pub mod lrs;
pub mod resolver;
pub mod resource;
pub mod routing;
pub mod server;
pub mod session;
// xDS for simulated tests: a control plane that changes mid-run.
#[cfg(all(compio_sim, any(test, feature = "control-plane")))]
#[doc(hidden)]
pub mod sim;

#[cfg(test)]
mod authority_tests;
#[cfg(test)]
mod channel_tests;
#[cfg(test)]
mod full_path_tests;
mod pb;
#[cfg(test)]
mod testing;
