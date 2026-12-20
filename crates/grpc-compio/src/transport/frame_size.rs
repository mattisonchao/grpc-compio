/// `size` moved into the range HTTP/2 allows for `SETTINGS_MAX_FRAME_SIZE`
/// (RFC 9113 6.5.2), which h2 insists on.
pub(crate) fn legal_frame_size(size: u32) -> u32 {
    size.clamp(16_384, 16_777_215)
}
