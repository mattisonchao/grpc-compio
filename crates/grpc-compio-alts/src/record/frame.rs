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

/// The negotiated frame size is never below this, and is this when the peer
/// doesn't say (older peers, gRPC Go).
const MIN_NEGOTIATED_FRAME_SIZE: usize = 16 * 1024;
/// The maximum frame size this side advertises in the handshake unless the
/// user sets one.
pub(crate) const ADVERTISED_MAX_FRAME_SIZE: usize = 1024 * 1024;

/// The maximum frame size to seal with, given the one this side advertised
/// (`None`: the default) and the one the peer's handshake result reports
/// (`0`: the peer didn't say).
pub(crate) fn negotiated_max_frame_size(local: Option<usize>, peer: u32) -> usize {
    if peer == 0 {
        return MIN_NEGOTIATED_FRAME_SIZE;
    }
    let peer = usize::try_from(peer).unwrap_or(usize::MAX);
    peer.min(local.unwrap_or(ADVERTISED_MAX_FRAME_SIZE))
        .max(MIN_NEGOTIATED_FRAME_SIZE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiation_takes_the_smaller_size_within_limits() {
        // The peer didn't say: the floor, whatever this side asked for.
        assert_eq!(negotiated_max_frame_size(None, 0), 16 * 1024);
        assert_eq!(negotiated_max_frame_size(Some(1 << 20), 0), 16 * 1024);
        // The smaller of the two.
        assert_eq!(negotiated_max_frame_size(None, 64 * 1024), 64 * 1024);
        assert_eq!(
            negotiated_max_frame_size(Some(32 * 1024), 64 * 1024),
            32 * 1024
        );
        // This side's default is 1 MiB.
        assert_eq!(negotiated_max_frame_size(None, 8 << 20), 1 << 20);
        assert_eq!(negotiated_max_frame_size(Some(4 << 20), 8 << 20), 4 << 20);
        // Never below the floor.
        assert_eq!(negotiated_max_frame_size(None, 1024), 16 * 1024);
        assert_eq!(negotiated_max_frame_size(Some(1024), 1 << 20), 16 * 1024);
    }
}
