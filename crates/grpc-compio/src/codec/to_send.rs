use super::compression::CompressionEncoding;

/// A message on its way to a call's outbox, client or server.
pub(crate) enum ToSend {
    /// Sent as it is.
    Plain(bytes::Bytes),
    /// Compressed with the encoding as it is queued, so the call's hooks
    /// and observers see its plain bytes.
    Compress(bytes::Bytes, CompressionEncoding),
    /// Already compressed by the caller: its plain bytes are unknown.
    Compressed(bytes::Bytes),
}
