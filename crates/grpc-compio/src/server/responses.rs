use std::future::poll_fn;
use std::rc::Rc;

use bytes::Bytes;
use http::HeaderMap;

use super::CallHandle;
use crate::Status;
use crate::codec::{CompressionEncoding, ToSend};

/// The response messages of a call.
pub struct Responses {
    pub(super) call: Rc<dyn CallHandle>,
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
    pub fn set_metadata(&mut self, metadata: HeaderMap) {
        self.call.set_initial_metadata(metadata);
    }

    /// Sends `message` (encoded, without its prefix). It is queued with the
    /// call's other unsent messages, which go out together as the
    /// transport has room, and before the call's status; this waits while
    /// about 32 KiB is queued.
    pub async fn send(&mut self, message: Bytes) -> Result<(), Status> {
        self.send_message(ToSend::Plain(message)).await
    }

    /// Sends `message`, already compressed with the encoding that the
    /// response metadata names in `grpc-encoding`, with the compressed flag.
    pub async fn send_compressed(&mut self, message: Bytes) -> Result<(), Status> {
        self.send_message(ToSend::Compressed(message)).await
    }

    /// Sends `message`, compressed with `encoding` as it is queued, so the
    /// call's observer sees its plain bytes.
    pub(crate) async fn send_compressing(
        &mut self,
        message: Bytes,
        encoding: CompressionEncoding,
    ) -> Result<(), Status> {
        self.send_message(ToSend::Compress(message, encoding)).await
    }

    async fn send_message(&mut self, message: ToSend) -> Result<(), Status> {
        let mut message = Some(message);
        poll_fn(|cx| self.call.poll_send(cx, &mut message)).await
    }
}
