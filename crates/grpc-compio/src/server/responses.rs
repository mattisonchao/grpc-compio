use std::future::poll_fn;
use std::rc::Rc;

use super::CallHandle;
use crate::Status;
use crate::codec::{CompressionEncoding, ToSend};
use crate::metadata::MetadataMap;
use bytes::Bytes;

/// The response messages of a call.
pub struct Responses {
    pub(super) call: Rc<dyn CallHandle>,
    /// Set by [`Responses::send_last_message`]: nothing more is sent.
    pub(super) ended: bool,
}

impl std::fmt::Debug for Responses {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Responses")
    }
}

impl Responses {
    /// Sends the response headers (with the metadata set so far) now,
    /// instead of with the first message. Streaming responses do this as
    /// soon as the handler returns, so the client sees the headers even
    /// before the first message.
    pub fn send_headers(&mut self) {
        self.call.request_headers();
    }

    /// Sets the metadata sent in the response headers. Takes effect only
    /// before the headers go out (or, with no message, in the Trailers-Only
    /// response).
    pub fn set_metadata(&mut self, metadata: MetadataMap) {
        self.call.set_initial_metadata(metadata.into_headers());
    }

    /// Sends `message` (encoded, without its prefix). It is queued with the
    /// call's other unsent messages, which go out together as the
    /// transport has room, and before the call's status; this waits while
    /// about 32 KiB is queued.
    pub async fn send_message(&mut self, message: Bytes) -> Result<(), Status> {
        self.send_item(ToSend::Plain(message)).await
    }

    /// Sends `message`, already compressed with the encoding that the
    /// response metadata names in `grpc-encoding`, with the compressed flag.
    pub async fn send_compressed_message(&mut self, message: Bytes) -> Result<(), Status> {
        self.send_item(ToSend::Compressed(message)).await
    }

    /// Sends `message` as the last of the call, as a client's
    /// [`ClientStream::send_last_message`](crate::client::ClientStream::send_last_message):
    /// a later send fails with `Internal`. The handler then returns the
    /// call's status, which goes out after the message.
    pub async fn send_last_message(&mut self, message: Bytes) -> Result<(), Status> {
        let sent = self.send_item(ToSend::Plain(message)).await;
        self.ended = true;
        sent
    }

    /// Sends `message`, compressed with `encoding` as it is queued, so the
    /// call's observer sees its plain bytes.
    pub(crate) async fn send_compressing(
        &mut self,
        message: Bytes,
        encoding: CompressionEncoding,
    ) -> Result<(), Status> {
        self.send_item(ToSend::Compress(message, encoding)).await
    }

    async fn send_item(&mut self, message: ToSend) -> Result<(), Status> {
        if self.ended {
            return Err(Status::internal("a message sent after the last message"));
        }
        let mut message = Some(message);
        poll_fn(|cx| self.call.poll_send(cx, &mut message)).await
    }
}
