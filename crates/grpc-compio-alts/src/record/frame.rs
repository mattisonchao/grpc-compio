//! Frame layout and frame size limits.

/// The length field: a u32 LE counting the bytes after it.
pub(super) const LENGTH_FIELD: usize = 4;
/// The message type field, after the length.
pub(super) const TYPE_FIELD: usize = 4;
/// Both header fields.
pub(super) const HEADER: usize = LENGTH_FIELD + TYPE_FIELD;
/// The GCM tag after the ciphertext.
pub(super) const TAG: usize = 16;
/// The message type of every record protocol frame.
pub(super) const MESSAGE_TYPE: u32 = 6;

/// The smallest maximum frame size a protector takes; smaller settings are
/// raised to it.
pub(super) const MIN_FRAME_SIZE: usize = 1024;
/// The largest frame accepted from a peer, and the largest maximum frame
/// size a protector takes. Frame sizes are values of the length field.
pub(super) const MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;
