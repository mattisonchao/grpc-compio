//! Call taps: sync hooks that see each event of one client call, for
//! logging.

use crate::metadata::MetadataMap;

/// Sees the events of one call on the client, in order, for logging. Set
/// on a call with [`ClientStream::tap`](super::ClientStream::tap), usually
/// by a wrapper around a channel (an implementation of
/// [`GrpcService`](super::GrpcService)); the end of the call, with its
/// status, comes to [`ClientStream::on_end`](super::ClientStream::on_end)
/// right after the last event here.
///
/// The hooks are sync and run inline with the call, while it is busy: they
/// should only record, and must not use the call's `ClientStream`. Every
/// hook has an empty default. Message bytes are the ones the call has
/// anyway; nothing is copied for a tap, and a call with no tap does no
/// more than check that it has none.
pub trait CallTap: 'static {
    /// A request message was queued to go out: its serialized bytes,
    /// before compression, without the gRPC prefix. Messages queued with
    /// [`ClientStream::send_compressed_message`](super::ClientStream::send_compressed_message)
    /// are not seen: the call never has their plain bytes.
    fn on_message_sent(&self, message: &[u8]) {
        let _ = message;
    }

    /// The caller ended the request (half-close).
    fn on_half_close(&self) {}

    /// The response headers arrived. Not called for a response that is
    /// only a status (Trailers-Only): its headers are the trailers.
    fn on_headers(&self, headers: &MetadataMap) {
        let _ = headers;
    }

    /// A response message was read: its serialized bytes, decompressed,
    /// without the gRPC prefix.
    fn on_message_received(&self, message: &[u8]) {
        let _ = message;
    }

    /// The response's trailers arrived (with `grpc-status` and the rest of
    /// the status), or its only header block, for a Trailers-Only response.
    /// A call that ends without them (cancelled, past its deadline, or
    /// broken) has no trailers.
    fn on_trailers(&self, trailers: &MetadataMap) {
        let _ = trailers;
    }
}
