//! Record protocol errors.

/// Why the record protocol refused a key, a frame or an operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub(crate) enum RecordError {
    /// The handshake agreed on a record protocol this crate doesn't speak.
    #[error("unsupported ALTS record protocol {0:?}")]
    UnknownProtocol(String),
    /// The handshake's key material is too short for the record protocol.
    #[error("{protocol} needs {needed} bytes of key data, got {actual}")]
    KeyTooShort {
        /// The record protocol's name.
        protocol: &'static str,
        /// The bytes it needs.
        needed: usize,
        /// The bytes the handshake gave.
        actual: usize,
    },
    /// A frame's length field is above the largest frame accepted.
    #[error("ALTS frame length {0} is above the limit of {limit}", limit = super::frame::MAX_FRAME_SIZE)]
    FrameTooLarge(usize),
    /// A frame's length field is too small to hold the type and the tag.
    #[error("ALTS frame length {0} is too short for a sealed frame")]
    FrameTooShort(usize),
    /// A frame's message type isn't the record protocol's.
    #[error("unexpected ALTS frame message type {0}")]
    MessageType(u32),
    /// A frame failed authentication: it was altered, or sealed under another
    /// key or counter.
    #[error("ALTS frame failed authentication")]
    Authentication,
    /// A direction's frame counter ran out; the connection must close.
    #[error("ALTS frame counter ran out; the connection must be closed")]
    CounterOverflow,
}
