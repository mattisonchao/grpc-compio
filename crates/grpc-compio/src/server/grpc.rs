//! The helper generated servers call to run each kind of method, as tonic's
//! `server::Grpc` does.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

use bytes::BytesMut;
use futures_core::Stream;
use http::{Extensions, HeaderMap};

use crate::codec::compression::{
    ACCEPT_ENCODING_HEADER, CallCompression, CompressionLevel, DefaultCompressionLevel,
    ENCODING_HEADER,
};
use crate::codec::{
    Codec, CompressionEncoding, DEFAULT_MAX_RECV_MESSAGE_SIZE, DEFAULT_MAX_SEND_MESSAGE_SIZE,
    EnabledCompressionEncodings, ResponseItem, SingleMessageCompressionOverride, Streaming,
    decode_message, encode_message_in,
};
use crate::metadata::MetadataMap;
use crate::response::take_trailers;
use crate::server::Call;
use crate::server::stop::EndOnShutdown;
use crate::{Code, Request, Response, Status};

/// Runs calls of one method with codec `C`: decodes requests, calls the
/// handler, encodes responses.
#[derive(Debug)]
pub struct Grpc<C> {
    codec: C,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
    /// The encodings accepted for requests.
    accept_compression_encodings: EnabledCompressionEncodings,
    /// The encodings responses may be sent with.
    send_compression_encodings: EnabledCompressionEncodings,
}

impl<C: Codec> Grpc<C> {
    /// A helper using `codec`, with tonic's default limits: 4 MiB to decode,
    /// no limit to encode. No compression is enabled.
    pub fn new(codec: C) -> Self {
        Grpc {
            codec,
            max_decoding_message_size: DEFAULT_MAX_RECV_MESSAGE_SIZE,
            max_encoding_message_size: DEFAULT_MAX_SEND_MESSAGE_SIZE,
            accept_compression_encodings: EnabledCompressionEncodings::default(),
            send_compression_encodings: EnabledCompressionEncodings::default(),
        }
    }

    /// Accepts requests compressed with `encoding`.
    ///
    /// A request in an encoding that isn't accepted fails with
    /// `Unimplemented`, and the answer lists the accepted ones in
    /// `grpc-accept-encoding`.
    pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
        self.accept_compression_encodings.enable(encoding);
        self
    }

    /// Compresses responses with `encoding` when the client accepts it (in
    /// its `grpc-accept-encoding`). With several enabled, the client's first
    /// choice among them is used.
    pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
        self.send_compression_encodings.enable(encoding);
        self
    }

    /// Accepts requests in every encoding of `encodings`, as
    /// [`accept_compressed`](Self::accept_compressed) does for one: what
    /// generated servers pass from their builder options.
    pub fn accept_compressed_encodings(mut self, encodings: EnabledCompressionEncodings) -> Self {
        for &encoding in CompressionEncoding::ENCODINGS {
            if encodings.is_enabled(encoding) {
                self = self.accept_compressed(encoding);
            }
        }
        self
    }

    /// Compresses responses with the encodings of `encodings`, as
    /// [`send_compressed`](Self::send_compressed) does for one: what
    /// generated servers pass from their builder options.
    pub fn send_compressed_encodings(mut self, encodings: EnabledCompressionEncodings) -> Self {
        for &encoding in CompressionEncoding::ENCODINGS {
            if encodings.is_enabled(encoding) {
                self = self.send_compressed(encoding);
            }
        }
        self
    }

    /// The largest request message accepted, once decompressed. Default
    /// (and `None`) 4 MiB, as tonic's.
    pub fn max_decoding_message_size(mut self, limit: impl Into<Option<usize>>) -> Self {
        self.max_decoding_message_size = limit.into().unwrap_or(DEFAULT_MAX_RECV_MESSAGE_SIZE);
        self
    }

    /// The largest response message sent. Default (and `None`): no limit.
    pub fn max_encoding_message_size(mut self, limit: impl Into<Option<usize>>) -> Self {
        self.max_encoding_message_size = limit.into().unwrap_or(DEFAULT_MAX_SEND_MESSAGE_SIZE);
        self
    }

    /// Runs a unary call: one request message in, one response message out.
    pub async fn unary<F, Fut>(&mut self, mut call: Call, handler: F) -> Status
    where
        F: FnOnce(Request<C::Decode>) -> Fut,
        Fut: Future<Output = Result<Response<C::Encode>, Status>>,
    {
        let compression = match self.start(&mut call) {
            Ok(compression) => compression,
            Err(status) => return status,
        };
        let request = match self.single_request(&mut call).await {
            Ok(request) => request,
            Err(status) => return status,
        };
        let response = match handler(request).await {
            Ok(response) => response,
            Err(status) => return status,
        };
        self.send_one(&mut call, response, compression).await
    }

    /// Runs a client-streaming call: a stream of request messages in, one
    /// response message out.
    pub async fn client_streaming<F, Fut>(&mut self, mut call: Call, handler: F) -> Status
    where
        F: FnOnce(Request<Streaming<C::Decode>>) -> Fut,
        Fut: Future<Output = Result<Response<C::Encode>, Status>>,
    {
        let compression = match self.start(&mut call) {
            Ok(compression) => compression,
            Err(status) => return status,
        };
        let request = self.streaming_request(&mut call);
        let response = match handler(request).await {
            Ok(response) => response,
            Err(status) => return status,
        };
        self.send_one(&mut call, response, compression).await
    }

    /// Runs a server-streaming call: one request message in, a stream of
    /// response messages out. Each item is a message, or an
    /// [`Outgoing`](crate::codec::Outgoing) message with its
    /// [`WriteOptions`](crate::codec::WriteOptions).
    pub async fn server_streaming<F, Fut, S>(&mut self, mut call: Call, handler: F) -> Status
    where
        F: FnOnce(Request<C::Decode>) -> Fut,
        Fut: Future<Output = Result<Response<S>, Status>>,
        S: Stream,
        S::Item: ResponseItem<C::Encode>,
    {
        let compression = match self.start(&mut call) {
            Ok(compression) => compression,
            Err(status) => return status,
        };
        let request = match self.single_request(&mut call).await {
            Ok(request) => request,
            Err(status) => return status,
        };
        let response = match handler(request).await {
            Ok(response) => response,
            Err(status) => return status,
        };
        self.send_stream(&mut call, response, compression).await
    }

    /// Runs a bidirectional streaming call. Response items are as for
    /// [`server_streaming`](Self::server_streaming).
    pub async fn streaming<F, Fut, S>(&mut self, mut call: Call, handler: F) -> Status
    where
        F: FnOnce(Request<Streaming<C::Decode>>) -> Fut,
        Fut: Future<Output = Result<Response<S>, Status>>,
        S: Stream,
        S::Item: ResponseItem<C::Encode>,
    {
        let compression = match self.start(&mut call) {
            Ok(compression) => compression,
            Err(status) => return status,
        };
        let request = self.streaming_request(&mut call);
        let response = match handler(request).await {
            Ok(response) => response,
            Err(status) => return status,
        };
        self.send_stream(&mut call, response, compression).await
    }

    /// Sets up the call's request messages: their size limit, and their
    /// encoding from `grpc-encoding`, which must be one accepted. Returns how
    /// the responses may be compressed, from the client's
    /// `grpc-accept-encoding` and the server's default level.
    fn start(&self, call: &mut Call) -> Result<ResponseCompression, Status> {
        let request_encoding = CompressionEncoding::from_encoding_header(
            call.headers(),
            self.accept_compression_encodings,
        )?;
        call.requests
            .set_max_decoding_message_size(self.max_decoding_message_size);
        call.requests.set_encoding(request_encoding);
        let default_level = call
            .extensions_mut()
            .remove::<DefaultCompressionLevel>()
            .map(|level| level.0);
        Ok(ResponseCompression {
            usable: self
                .send_compression_encodings
                .accepted_by_peer(call.headers()),
            default_level,
        })
    }

    /// The handler's request for a call with one request message.
    async fn single_request(&mut self, call: &mut Call) -> Result<Request<C::Decode>, Status> {
        let decoder = &mut self.codec.decoder();
        let message = call
            .requests
            .single_with(|bytes| decode_message(decoder, bytes))
            .await?;
        Ok(to_request(call, message))
    }

    /// The handler's request for a call whose request messages stream.
    fn streaming_request(&mut self, call: &mut Call) -> Request<Streaming<C::Decode>> {
        let handle = call.requests.handle();
        let requests = std::mem::replace(&mut call.requests, handle);
        let streaming = requests.into_streaming(self.codec.decoder());
        to_request(call, streaming)
    }

    /// The response headers: the handler's metadata, and the encodings.
    fn response_headers(
        &self,
        metadata: MetadataMap,
        encoding: Option<CompressionEncoding>,
    ) -> HeaderMap {
        let mut headers = metadata.into_sanitized_headers();
        headers.remove(ENCODING_HEADER);
        headers.remove(ACCEPT_ENCODING_HEADER);
        if let Some(encoding) = encoding {
            headers.insert(ENCODING_HEADER, encoding.into_header_value());
        }
        if let Some(accepted) = self
            .accept_compression_encodings
            .into_accept_encoding_header_value()
        {
            headers.insert(ACCEPT_ENCODING_HEADER, accepted);
        }
        headers
    }

    /// Sends a single response message and ends the call with OK and the
    /// response's trailers. The response may turn compression off for its
    /// message.
    async fn send_one(
        &mut self,
        call: &mut Call,
        response: Response<C::Encode>,
        compression: ResponseCompression,
    ) -> Status {
        let (metadata, message, mut extensions) = response.into_parts();
        let encoding = compression.choose(&extensions);
        let trailers = take_trailers(&mut extensions);
        call.responses.set_metadata(MetadataMap::from_headers(
            self.response_headers(metadata, encoding),
        ));
        let compress = encoding.filter(|_| !compression_disabled(&extensions));
        let mut encoder = self.codec.encoder();
        if let Err(status) = self
            .send(call, &mut encoder, message, compress, &mut BytesMut::new())
            .await
        {
            return status;
        }
        ok_with(trailers)
    }

    /// Sends every message of the handler's stream. The end of the stream,
    /// or a message sent as the last, ends the call with OK and the
    /// response's trailers. An error item ends it with that status; an `Ok`
    /// one, with its metadata added to the response's trailers. A message
    /// may go uncompressed by its options. A response marked
    /// [`EndOnShutdown`] ends with its status once the server's shutdown
    /// starts.
    async fn send_stream<S>(
        &mut self,
        call: &mut Call,
        response: Response<S>,
        compression: ResponseCompression,
    ) -> Status
    where
        S: Stream,
        S::Item: ResponseItem<C::Encode>,
    {
        let (metadata, stream, mut extensions) = response.into_parts();
        let encoding = compression.choose(&extensions);
        let trailers = take_trailers(&mut extensions);
        let end_on_shutdown = extensions
            .remove::<EndOnShutdown>()
            .map(|EndOnShutdown(status)| (call.shutdown_started(), status));
        call.responses.set_metadata(MetadataMap::from_headers(
            self.response_headers(metadata, encoding),
        ));
        // Headers go out now, as tonic does: a client may wait for them
        // before it sends its first message.
        call.responses.send_headers();
        let mut stream = pin!(stream);
        let mut encoder = self.codec.encoder();
        let mut buf = BytesMut::new();
        loop {
            // The next item, or the status that ends the stream on shutdown.
            let next = poll_fn(|cx| {
                if let Some((started, status)) = &end_on_shutdown
                    && started.poll_fired(cx).is_ready()
                {
                    return Poll::Ready(Err(status.clone()));
                }
                stream.as_mut().poll_next(cx).map(Ok)
            })
            .await;
            let item = match next {
                Ok(item) => item,
                Err(status) => return with_trailers(status, trailers),
            };
            let (message, options) = match item.map(ResponseItem::into_outgoing) {
                None => return ok_with(trailers),
                Some(Err(status)) if status.code() == Code::Ok => {
                    return with_trailers(status, trailers);
                }
                Some(Err(status)) => return status,
                Some(Ok(outgoing)) => outgoing.into_parts(),
            };
            let compress = encoding.filter(|_| options.is_compression_enabled());
            if let Err(status) = self
                .send(call, &mut encoder, message, compress, &mut buf)
                .await
            {
                return status;
            }
            if options.is_last_message() {
                // Nothing more is read: the message goes out with the
                // trailers.
                return ok_with(trailers);
            }
        }
    }

    /// Encodes `message`, compresses it with `compress` if any, and sends it.
    async fn send(
        &self,
        call: &mut Call,
        encoder: &mut C::Encoder,
        message: C::Encode,
        compress_with: Option<CompressionEncoding>,
        buf: &mut BytesMut,
    ) -> Result<(), Status> {
        let bytes = encode_message_in(encoder, message, self.max_encoding_message_size, buf)?;
        match compress_with {
            None => call.responses.send_message(bytes).await,
            Some(encoding) => call.responses.send_compressing(bytes, encoding).await,
        }
    }
}

/// How a call's responses may be compressed, worked out from its request.
#[derive(Debug, Clone, Copy)]
struct ResponseCompression {
    /// The encodings the service sends with that the client accepts, in
    /// the client's order.
    usable: EnabledCompressionEncodings,
    /// The server's default level, if it has one.
    default_level: Option<CompressionLevel>,
}

impl ResponseCompression {
    /// The encoding of the responses: the one the response's level picks,
    /// else the server's default level, else the client's first choice.
    fn choose(&self, extensions: &Extensions) -> Option<CompressionEncoding> {
        // A response sets only a level: `Response` has no per-call encoding.
        let level = match extensions.get::<CallCompression>() {
            Some(CallCompression::Level(level)) => Some(*level),
            _ => self.default_level,
        };
        match level {
            Some(level) => level.pick(self.usable),
            None => self.usable.first(),
        }
    }
}

/// Whether the handler turned compression off for its response.
fn compression_disabled(extensions: &Extensions) -> bool {
    extensions.get::<SingleMessageCompressionOverride>()
        == Some(&SingleMessageCompressionOverride::Disable)
}

/// An `Ok` status carrying `trailers`.
fn ok_with(trailers: Option<MetadataMap>) -> Status {
    match trailers {
        Some(trailers) => Status::with_metadata(Code::Ok, "", trailers),
        None => Status::ok(""),
    }
}

/// `status` with its metadata added to `trailers`.
fn with_trailers(mut status: Status, trailers: Option<MetadataMap>) -> Status {
    if let Some(mut trailers) = trailers {
        trailers.merge(std::mem::take(status.metadata_mut()));
        *status.metadata_mut() = trailers;
    }
    status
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
