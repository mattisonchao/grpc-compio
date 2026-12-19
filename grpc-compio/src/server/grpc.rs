//! The helper generated servers call to run each kind of method, as tonic's
//! `server::Grpc` does.

use std::future::Future;

use crate::codec::{
    Codec, DEFAULT_MAX_RECV_MESSAGE_SIZE, DEFAULT_MAX_SEND_MESSAGE_SIZE, decode_message,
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
    pub async fn unary<F, Fut>(&mut self, mut call: Call<'_>, handler: F) -> Status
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
}

/// Builds the handler's `Request` from the call's head and `message`.
fn to_request<T>(call: &mut Call<'_>, message: T) -> Request<T> {
    let deadline = call.deadline();
    let (headers, extensions) = call.take_parts();
    let mut request = Request::from_parts(MetadataMap::from_headers(headers), extensions, message);
    if let Some(deadline) = deadline {
        request.set_deadline(deadline);
    }
    request
}
