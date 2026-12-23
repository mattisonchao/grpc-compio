//! The public API on its own: codecs, metadata, requests, statuses, routing,
//! the runtime, and every public path.
//!
//! One test binary per area: fewer binaries build and link faster. Each module
//! was a test file of its own.

mod accessors;
mod auth_info;
mod codec;
mod codec_api;
mod codegen;
#[cfg(all(feature = "client", feature = "server"))]
#[path = "../common/mod.rs"]
mod common;
#[cfg(all(feature = "client", feature = "server"))]
mod custom_codec;
mod deprecated;
mod metadata;
mod metadata_api;
mod placement;
#[cfg(feature = "server")]
mod propagator_debug;
mod public_api;
mod request;
mod rt;
mod rt_api;
mod status;
#[cfg(unix)]
mod unix_socket_files;
