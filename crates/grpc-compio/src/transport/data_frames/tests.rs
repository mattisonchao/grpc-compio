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
