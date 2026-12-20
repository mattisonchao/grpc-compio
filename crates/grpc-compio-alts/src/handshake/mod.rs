//! The ALTS handshake as a sans-IO state machine: it takes the peer's bytes
//! and the handshaker service's responses, and says what to do next (send a
//! request to the service, send bytes to the peer, read from the peer, or
//! stop with the result). It does no I/O; `handshaker_client` drives it.

mod error;
mod machine;
mod options;
mod result;

pub(crate) use error::HandshakeError;
pub(crate) use machine::Action;
pub(crate) use machine::Handshake;
pub(crate) use options::ClientOptions;
pub(crate) use options::MAX_FRAME_SIZE;
pub(crate) use options::MIN_FRAME_SIZE;
pub(crate) use options::ServerOptions;
pub(crate) use result::HandshakeResult;
// Only the C++ interop test uses it, and that runs on compio only.
#[cfg(all(test, not(compio_sim)))]
pub(crate) use result::local_rpc_versions;
pub(crate) use result::service_account;
