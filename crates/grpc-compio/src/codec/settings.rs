/// Largest message, after decompression, accepted unless configured
/// otherwise: 4 MiB, as in other gRPC implementations.
pub(crate) const DEFAULT_MAX_RECV_MESSAGE_SIZE: usize = 4 << 20;

/// Outgoing messages are not limited unless configured.
pub(crate) const DEFAULT_MAX_SEND_MESSAGE_SIZE: usize = usize::MAX;

/// How a codec wants its message buffers sized.
///
/// `buffer_size` is the capacity allocated up front for each message an
/// encoder writes; the buffer grows beyond it when a message needs more. A
/// larger value avoids reallocating for big messages at the cost of memory
/// per call. It defaults to 8 KiB.
///
/// `yield_threshold` is accepted for compatibility with codecs written for
/// other gRPC libraries; this crate does not use it. It defaults to 32 KiB.
#[derive(Clone, Copy, Debug)]
pub struct BufferSettings {
    pub(crate) buffer_size: usize,
    #[allow(dead_code)]
    yield_threshold: usize,
}

impl BufferSettings {
    /// Settings with the given initial buffer size and yield threshold, both
    /// in bytes.
    pub fn new(buffer_size: usize, yield_threshold: usize) -> Self {
        BufferSettings {
            buffer_size,
            yield_threshold,
        }
    }
}

impl Default for BufferSettings {
    fn default() -> Self {
        BufferSettings::new(8 << 10, 32 << 10)
    }
}
