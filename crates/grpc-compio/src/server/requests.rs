use std::future::poll_fn;
use std::rc::Rc;

use bytes::Bytes;

use super::CallHandle;
use crate::Status;
use crate::codec::CompressionEncoding;

/// The request messages of a call.
pub struct Requests {
    pub(super) call: Rc<dyn CallHandle>,
}

impl std::fmt::Debug for Requests {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Requests")
    }
}

impl Requests {
    /// The next request message, or `None` once the client has sent them
    /// all.
    ///
    /// An error ends the call with its status: a message over the size
    /// limit, a compressed one that the call has no encoding for (see
    /// [`set_encoding`](Requests::set_encoding)) or that doesn't
    /// decompress, or one cut short by the end of the request.
    pub async fn message(&mut self) -> Result<Option<Bytes>, Status> {
        poll_fn(|cx| self.call.poll_next(cx)).await
    }

    /// The one message of a call to a method that isn't client streaming.
    /// Like grpc-go, it waits for the end of the request and fails with
    /// `Internal` when there are no messages or more than one.
    pub async fn single(&mut self) -> Result<Bytes, Status> {
        self.single_with(Ok).await
    }

    /// As [`single`](Requests::single), with `decode` run on the message as
    /// soon as it arrives: a message that fails to decode ends the call at
    /// once, without waiting for the end of the request (as other gRPC
    /// servers do).
    pub(crate) async fn single_with<T>(
        &mut self,
        decode: impl FnOnce(Bytes) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let Some(message) = self.message().await? else {
            return Err(self.call.fail(Status::internal(
                "no request message, where the method takes one",
            )));
        };
        let message = decode(message).map_err(|status| self.call.fail(status))?;
        match self.message().await? {
            None => Ok(message),
            Some(_) => Err(self.call.fail(Status::internal(
                "more than one request message, where the method takes one",
            ))),
        }
    }

    /// Sets the largest request message accepted, before the first read. A
    /// compressed message is held to it once decompressed too.
    pub fn set_max_decoding_message_size(&mut self, len: usize) {
        self.call.set_max_message_len(len);
    }

    /// Sets the encoding of the compressed request messages, from the
    /// call's `grpc-encoding`, before the first read. With none (the
    /// default), a compressed message fails with `Internal`. Uncompressed
    /// messages are taken either way.
    pub fn set_encoding(&mut self, encoding: Option<CompressionEncoding>) {
        self.call.set_encoding(encoding);
    }

    /// Whether the last message [`message`](Requests::message) (or
    /// [`single`](Requests::single)) gave arrived compressed, with the
    /// compressed flag set, before it was decompressed. For servers that
    /// must check how a client sent a message, as gRPC's compression
    /// interop cases do.
    pub fn is_last_message_compressed(&self) -> bool {
        self.call.last_compressed()
    }
}

impl Requests {
    /// Turns the request messages into a stream of decoded messages, for a
    /// client-streaming or bidirectional method.
    pub fn into_streaming<T>(
        self,
        decoder: impl crate::codec::Decoder<Item = T, Error = Status> + 'static,
    ) -> crate::codec::Streaming<T> {
        crate::codec::Streaming::new(Box::new(ServerSource(self.call)), decoder)
    }
}

/// The server side of a call, as a source of request messages.
pub(super) struct ServerSource(Rc<dyn CallHandle>);

impl crate::codec::MessageSource for ServerSource {
    fn poll_message(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Option<Bytes>, Status>> {
        self.0.poll_next(cx)
    }

    fn buffered(&self) -> usize {
        self.0.buffered()
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }
}

impl Requests {
    /// Another handle to the same call's request messages.
    pub(crate) fn handle(&self) -> Requests {
        Requests {
            call: self.call.clone(),
        }
    }
}
