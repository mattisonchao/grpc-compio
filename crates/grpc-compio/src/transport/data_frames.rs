/// The budget h2 gets for small DATA frames on a connection whose receive
/// window is `connection_window` bytes.
///
/// h2 charges every non-final DATA frame shorter than 256 bytes against a
/// connection-wide budget, `256 - len` bytes each, and credits the charge
/// back when the application takes the frame. A connection whose budget
/// runs out is closed with `ENHANCE_YOUR_CALM` ("too_many_data_frames").
/// h2 decodes every frame already read from the socket in one go, before
/// any call can take one, so a peer that sends a burst of small messages,
/// one per frame, within its flow-control window spends the budget no
/// matter how fast the calls read. h2's default budget, half the
/// connection window but at least 25,600 bytes, does not cover that
/// burst: with 65,535-byte windows, 200 messages of 30 bytes are enough.
/// gRPC C++ and grpc-go don't count frames at all; they bound the bytes
/// a peer can send with flow control.
///
/// So the budget covers a whole window of small frames: 32 MiB, or half
/// the window as h2's default when that is more. A peer that sends tiny
/// frames to waste memory can still only park about 128k frames in h2
/// (32 MiB / 255 bytes charged per 1-byte frame) before the connection is
/// closed: at about 100 bytes of h2 bookkeeping per frame, some 13 MB per
/// connection in the worst case.
///
/// In h2 0.4.21: `proto/streams/streams.rs:662` charges a frame as it is
/// received (`Counts::record_data_frame`, `proto/streams/counts.rs:120`),
/// `proto/streams/streams.rs:1544` credits it when `RecvStream::poll_data`
/// hands it over (`Counts::release_data_frame`, `counts.rs:142`), and
/// `proto/connection.rs:99` is the default (`DataFrameBudget::resolve`).
pub(crate) fn small_data_frame_budget(connection_window: u32) -> usize {
    const FLOOR: usize = 32 * 1024 * 1024;
    FLOOR.max(connection_window as usize / 2)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_window_of_small_frames_fits() {
        // 65,535 bytes of 35-byte frames: the smallest windows' worst
        // case for one-message frames.
        let frames = 65_535 / 35;
        assert!(small_data_frame_budget(65_535) >= frames * (256 - 35));
        assert_eq!(small_data_frame_budget(65_535), 32 * 1024 * 1024);
        // Large windows keep h2's own rule.
        assert_eq!(
            small_data_frame_budget(u32::MAX >> 1),
            (u32::MAX >> 2) as usize
        );
    }
}
