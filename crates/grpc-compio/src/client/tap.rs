//! Call taps: sync hooks inside the client that see each event of one
//! call. Observers ([`CallObserver`](crate::service::CallObserver)) see
//! calls through one; so does the slot-aware channel's hint reader.

use super::RetryStats;
use crate::Status;
use crate::metadata::MetadataMap;

/// Sees the events of one call on the client, in order. The hooks are sync
/// and run inline with the call, while it is busy: they must not use the
/// call's `ClientStream`. Every hook has an empty default. Message bytes are
/// the ones the call has anyway; nothing is copied for a tap, and a call
/// with no tap does no more than check that it has none.
pub(crate) trait Tap: 'static {
    /// A request message was queued to go out: its serialized bytes,
    /// before compression, without the gRPC prefix. Messages queued
    /// already compressed are not seen.
    fn on_message_queued(&self, message: &[u8]) {
        let _ = message;
    }

    /// A request message of `size` bytes on the wire went to the transport.
    fn on_message_sent(&self, size: usize) {
        let _ = size;
    }

    /// The caller ended the request (half-close).
    fn on_half_close(&self) {}

    /// The response headers arrived. Not called for a Trailers-Only
    /// response: its headers are the trailers.
    fn on_headers(&self, headers: &MetadataMap) {
        let _ = headers;
    }

    /// A response message was read: its serialized bytes, decompressed,
    /// without the gRPC prefix, and its `size` on the wire.
    fn on_message_received(&self, message: &[u8], size: usize) {
        let _ = (message, size);
    }

    /// The response's trailers arrived, or its only header block, for a
    /// Trailers-Only response.
    fn on_trailers(&self, trailers: &MetadataMap) {
        let _ = trailers;
    }

    /// The pick of the attempt in flight named the optional label `key` =
    /// `value` (gRFC A66), such as the locality of its endpoint.
    fn on_optional_label(&self, key: &str, value: &str) {
        let _ = (key, value);
    }

    /// The stream of the attempt in flight opened on a connection to `addr`.
    fn on_remote_addr(&self, addr: std::net::SocketAddr) {
        let _ = addr;
    }

    /// An attempt ended with `status`, and the call goes on with another.
    fn on_attempt_end(&self, status: &Status, transparent_retry: bool) {
        let _ = (status, transparent_retry);
    }

    /// The caller cancelled or dropped the call; `on_end` follows.
    fn on_cancel(&self) {}

    /// The call ended with `status`, after its hooks ran; `retry_stats` is
    /// what its attempts came to. Called once.
    fn on_end(&self, status: &Status, retry_stats: RetryStats) {
        let _ = (status, retry_stats);
    }
}
