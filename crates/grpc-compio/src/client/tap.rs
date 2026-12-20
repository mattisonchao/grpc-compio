//! Call taps: sync hooks that see each event of one client call, for
//! logging.

use super::{CallEvent, RetryStats};
use crate::Status;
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

    /// The pick of the attempt in flight named its endpoint's locality.
    fn on_locality(&self, locality: &str) {
        let _ = locality;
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

/// A [`CallTap`] set with `ClientStream::tap`, seen through a [`Tap`].
pub(crate) struct UserTap(pub(crate) Box<dyn CallTap>);

impl Tap for UserTap {
    fn on_message_queued(&self, message: &[u8]) {
        self.0.on_message_sent(message);
    }

    fn on_half_close(&self) {
        self.0.on_half_close();
    }

    fn on_headers(&self, headers: &MetadataMap) {
        self.0.on_headers(headers);
    }

    fn on_message_received(&self, message: &[u8], _size: usize) {
        self.0.on_message_received(message);
    }

    fn on_trailers(&self, trailers: &MetadataMap) {
        self.0.on_trailers(trailers);
    }
}

/// A hook set with `ClientStream::on_event`, seen through a [`Tap`].
pub(crate) struct EventTap(pub(crate) Box<dyn Fn(&CallEvent<'_>)>);

impl Tap for EventTap {
    fn on_message_sent(&self, size: usize) {
        (self.0)(&CallEvent::MessageSent { size });
    }

    fn on_message_received(&self, _message: &[u8], size: usize) {
        (self.0)(&CallEvent::MessageReceived { size });
    }

    fn on_locality(&self, locality: &str) {
        (self.0)(&CallEvent::Locality { locality });
    }

    fn on_attempt_end(&self, status: &Status, transparent_retry: bool) {
        (self.0)(&CallEvent::AttemptEnded {
            status,
            transparent_retry,
        });
    }

    fn on_end(&self, _status: &Status, retry_stats: RetryStats) {
        (self.0)(&CallEvent::CallEnded { retry_stats });
    }
}
