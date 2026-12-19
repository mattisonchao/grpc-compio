//! The helper generated servers call to run each kind of method, as tonic's
//! `server::Grpc` does.

use std::future::{Future, poll_fn};
use std::pin::pin;

use futures_core::Stream;

use crate::codec::{
    Codec, DEFAULT_MAX_RECV_MESSAGE_SIZE, DEFAULT_MAX_SEND_MESSAGE_SIZE, Streaming, decode_message,
    encode_message,
};
use crate::metadata::MetadataMap;
use crate::server::Call;
use crate::{Request, Response, Status};

/// Runs calls of one method with codec `C`: decodes requests, calls the
/// handler, encodes responses.
#[derive(Debug)]
pub struct Grpc<C> {
    codec: C,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
}

impl<C: Codec> Grpc<C> {
    /// A helper using `codec`, with tonic's default limits: 4 MiB to decode,
    /// no limit to encode.
    pub fn new(codec: C) -> Self {
        Grpc {
            codec,
            max_decoding_message_size: DEFAULT_MAX_RECV_MESSAGE_SIZE,
            max_encoding_message_size: DEFAULT_MAX_SEND_MESSAGE_SIZE,
        }
    }

    /// Sets the limits, as generated servers do from their builder options.
    pub fn apply_max_message_size_config(
        mut self,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    ) -> Self {
        if let Some(limit) = max_decoding_message_size {
            self.max_decoding_message_size = limit;
        }
        if let Some(limit) = max_encoding_message_size {
            self.max_encoding_message_size = limit;
        }
        self
    }

    /// Runs a unary call: one request message in, one response message out.
    pub async fn unary<F, Fut>(&mut self, mut call: Call, handler: F) -> Status
    where
        F: FnOnce(Request<C::Decode>) -> Fut,
        Fut: Future<Output = Result<Response<C::Encode>, Status>>,
    {
        call.requests
            .set_max_message_size(self.max_decoding_message_size);
        let bytes = match call.requests.single().await {
            Ok(bytes) => bytes,
            Err(status) => return status,
        };
        let message = match decode_message(&mut self.codec.decoder(), bytes) {
            Ok(message) => message,
            Err(status) => return status,
        };
        let request = to_request(&mut call, message);
        let response = match handler(request).await {
            Ok(response) => response,
            Err(status) => return status,
        };
        let (metadata, message, _extensions) = response.into_parts();
        call.responses
            .set_metadata(metadata.into_sanitized_headers());
        let bytes = match encode_message(
            &mut self.codec.encoder(),
            message,
            self.max_encoding_message_size,
        ) {
            Ok(bytes) => bytes,
            Err(status) => return status,
        };
        if let Err(status) = call.responses.send(bytes).await {
            return status;
        }
        Status::ok("")
    }

    /// Runs a client-streaming call: a stream of request messages in, one
    /// response message out.
    pub async fn client_streaming<F, Fut>(&mut self, mut call: Call, handler: F) -> Status
    where
        F: FnOnce(Request<Streaming<C::Decode>>) -> Fut,
        Fut: Future<Output = Result<Response<C::Encode>, Status>>,
    {
        let request = self.streaming_request(&mut call);
        let response = match handler(request).await {
            Ok(response) => response,
            Err(status) => return status,
        };
        self.send_one(&mut call, response).await
    }

    /// Runs a server-streaming call: one request message in, a stream of
    /// response messages out.
    pub async fn server_streaming<F, Fut, S>(&mut self, mut call: Call, handler: F) -> Status
    where
        F: FnOnce(Request<C::Decode>) -> Fut,
        Fut: Future<Output = Result<Response<S>, Status>>,
        S: Stream<Item = Result<C::Encode, Status>>,
    {
        call.requests
            .set_max_message_size(self.max_decoding_message_size);
        let bytes = match call.requests.single().await {
            Ok(bytes) => bytes,
            Err(status) => return status,
        };
        let message = match decode_message(&mut self.codec.decoder(), bytes) {
            Ok(message) => message,
            Err(status) => return status,
        };
        let request = to_request(&mut call, message);
        let response = match handler(request).await {
            Ok(response) => response,
            Err(status) => return status,
        };
        self.send_stream(&mut call, response).await
    }

    /// Runs a bidirectional streaming call.
    pub async fn streaming<F, Fut, S>(&mut self, mut call: Call, handler: F) -> Status
    where
        F: FnOnce(Request<Streaming<C::Decode>>) -> Fut,
        Fut: Future<Output = Result<Response<S>, Status>>,
        S: Stream<Item = Result<C::Encode, Status>>,
    {
        let request = self.streaming_request(&mut call);
        let response = match handler(request).await {
            Ok(response) => response,
            Err(status) => return status,
        };
        self.send_stream(&mut call, response).await
    }

    /// The handler's request for a call whose request messages stream.
    fn streaming_request(&mut self, call: &mut Call) -> Request<Streaming<C::Decode>> {
        call.requests
            .set_max_message_size(self.max_decoding_message_size);
        let handle = call.requests.handle();
        let requests = std::mem::replace(&mut call.requests, handle);
        let streaming = requests.into_streaming(self.codec.decoder());
        to_request(call, streaming)
    }

    /// Sends a single response message and ends the call with OK.
    async fn send_one(&mut self, call: &mut Call, response: Response<C::Encode>) -> Status {
        let (metadata, message, _extensions) = response.into_parts();
        call.responses
            .set_metadata(metadata.into_sanitized_headers());
        let bytes = match encode_message(
            &mut self.codec.encoder(),
            message,
            self.max_encoding_message_size,
        ) {
            Ok(bytes) => bytes,
            Err(status) => return status,
        };
        if let Err(status) = call.responses.send(bytes).await {
            return status;
        }
        Status::ok("")
    }

    /// Sends every message of the handler's stream. An error item ends the
    /// call with that status; the end of the stream ends it with OK.
    async fn send_stream<S>(&mut self, call: &mut Call, response: Response<S>) -> Status
    where
        S: Stream<Item = Result<C::Encode, Status>>,
    {
        let (metadata, stream, _extensions) = response.into_parts();
        call.responses
            .set_metadata(metadata.into_sanitized_headers());
        // Headers go out now, as tonic does: a client may wait for them
        // before it sends its first message.
        call.responses.send_headers();
        let mut stream = pin!(stream);
        let mut encoder = self.codec.encoder();
        loop {
            let item = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
            let message = match item {
                None => return Status::ok(""),
                Some(Err(status)) => return status,
                Some(Ok(message)) => message,
            };
            let bytes = match encode_message(&mut encoder, message, self.max_encoding_message_size)
            {
                Ok(bytes) => bytes,
                Err(status) => return status,
            };
            if let Err(status) = call.responses.send(bytes).await {
                return status;
            }
        }
    }
}

/// Builds the handler's `Request` from the call's head and `message`.
fn to_request<T>(call: &mut Call, message: T) -> Request<T> {
    let deadline = call.deadline();
    let (headers, extensions) = call.take_parts();
    let mut request = Request::from_parts(MetadataMap::from_headers(headers), extensions, message);
    if let Some(deadline) = deadline {
        request.set_deadline(deadline);
    }
    request
}
