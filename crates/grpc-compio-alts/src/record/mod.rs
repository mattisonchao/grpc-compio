//! The ALTS record protocol, sans-IO: what turns bytes into sealed frames
//! and back once the handshake has agreed on a key.
//!
//! A frame on the wire is
//!
//! ```text
//! length: u32 LE | message type: u32 LE (6) | AES-128-GCM ciphertext | tag (16 bytes)
//! ```
//!
//! where `length` counts everything after itself. Each direction numbers its
//! frames with a 96-bit little-endian counter that is the GCM nonce; the top
//! bit of its last byte is set on frames the server sends, so the two
//! directions never share a nonce. A counter that runs out is an error, never
//! a wrap. `ALTSRP_GCM_AES128_REKEY` derives a fresh AES key from the
//! counter every 2^16 frames and masks the nonce.

mod counter;
mod crypter;
mod error;
mod frame;
mod protector;
mod protocol;

pub(crate) use error::RecordError;
pub(crate) use frame::ADVERTISED_MAX_FRAME_SIZE;
pub(crate) use frame::negotiated_max_frame_size;
pub(crate) use protector::Protector;
pub(crate) use protocol::RecordProtocol;
pub(crate) use protocol::Side;
