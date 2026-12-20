//! The binaries of the multi-process end-to-end tests: `e2e-server`,
//! `e2e-client` and `e2e-control-plane`, which `tests/scenarios` starts as
//! separate processes over real sockets. Each binary's docs list its flags.

pub mod certs;
pub mod flags;
pub mod soak;

/// The e2e service (`proto/e2e.proto`).
#[allow(missing_docs, clippy::all)]
pub mod pb {
    grpc_compio::include_proto!("e2e");
}
