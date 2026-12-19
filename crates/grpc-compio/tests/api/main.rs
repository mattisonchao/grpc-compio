//! The public API on its own: codecs, metadata, requests, statuses, placement, core groups, the runtime and the simulator, and every public path.
//!
//! One test binary per area: fewer binaries build and link faster. Each
//! module was a test file of its own; they run on compio and under the
//! deterministic runtime unless they say otherwise.

mod codec;
#[cfg(all(feature = "client", feature = "server"))]
#[path = "../common/mod.rs"]
mod common;
mod core_group;
#[cfg(all(feature = "client", feature = "server"))]
mod custom_codec;
mod metadata;
mod placement;
mod public_api;
mod request;
mod rt;
mod sim;
mod status;
