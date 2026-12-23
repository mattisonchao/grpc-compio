//! The helper generated clients call to make each kind of call, as tonic's
//! `client::Grpc`.

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;

use bytes::BytesMut;
use futures_core::Stream;
use http::Extensions;
use tracing::{Instrument, Span};

use super::{ClientStream, GrpcService, ResponseSource};
use crate::codec::compression::{ACCEPT_ENCODING_HEADER, CallCompression, ENCODING_HEADER};
use crate::codec::{
    Codec, CompressionEncoding, DEFAULT_MAX_RECV_MESSAGE_SIZE, DEFAULT_MAX_SEND_MESSAGE_SIZE,
    EnabledCompressionEncodings, Outgoing, Streaming, ToSend, WriteOptions, decode_message,
    encode_message_in,
};
use crate::metadata::MetadataMap;
use crate::response::RemoteAddr;
use crate::service::CallType;
use crate::trace::CallTrace;
use crate::{Request, Response, Status, rt};

/// Makes calls on `T` (a [`Channel`](super::Channel), or a channel wrapped
/// by an interceptor). Methods take `&self`, so one client can run many
/// calls at once.
#[derive(Debug, Clone)]
pub struct Grpc<T> {
    inner: T,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
    /// The encodings accepted for responses.
    accept_compression_encodings: EnabledCompressionEncodings,
    /// The encoding requests are compressed with.
    send_compression_encoding: Option<CompressionEncoding>,
}

impl<T: GrpcService> Grpc<T> {
    /// A client on `inner`, with tonic's default limits: 4 MiB to decode, no
    /// limit to encode. No compression is enabled.
    pub fn new(inner: T) -> Self {
        Grpc {
            inner,
            max_decoding_message_size: DEFAULT_MAX_RECV_MESSAGE_SIZE,
            max_encoding_message_size: DEFAULT_MAX_SEND_MESSAGE_SIZE,
            accept_compression_encodings: EnabledCompressionEncodings::default(),
            send_compression_encoding: None,
        }
    }

    /// Compresses requests with `encoding`, named in `grpc-encoding`.
    ///
    /// The server must accept the encoding: a server that doesn't fails the
    /// call with `Unimplemented`.
    pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
        self.send_compression_encoding = Some(encoding);
        self
    }

    /// Accepts responses compressed with `encoding`, listed in
    /// `grpc-accept-encoding`. With several accepted, the server picks.
    pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
        self.accept_compression_encodings.enable(encoding);
        self
    }

    /// The largest response message accepted. A compressed message is held
    /// to it once decompressed too.
    pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
        self.max_decoding_message_size = limit;
        self
    }

    /// The largest request message sent.
    pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
        self.max_encoding_message_size = limit;
        self
    }

    /// The service calls are made on.
    pub fn inner(&self) -> &T {
        &self.inner
    }

    /// Opens a call of kind `call_type` with the metadata and options of
    /// `request`, which carries the kind in its extensions for the service
    /// it goes to. Once the call is open, its stream takes `trace` to record
    /// the end.
    async fn open(
        &self,
        path: &str,
        request: Request<()>,
        call_type: CallType,
        sender: Sender,
        trace: &mut Option<CallTrace>,
    ) -> Result<ClientStream, Status> {
        let (metadata, mut extensions, ()) = request.into_parts();
        extensions.insert(call_type);
        if let Some(trace) = trace.as_ref().filter(|t| !t.span().is_disabled()) {
            extensions.insert(super::observe::TraceSpan(trace.span().clone()));
        }
        let mut headers = metadata.into_headers();
        headers.remove(ENCODING_HEADER);
        headers.remove(ACCEPT_ENCODING_HEADER);
        if let Some(encoding) = sender.encoding {
            headers.insert(ENCODING_HEADER, encoding.into_header_value());
        }
        if let Some(accepted) = self
            .accept_compression_encodings
            .into_accept_encoding_header_value()
        {
            headers.insert(ACCEPT_ENCODING_HEADER, accepted);
        }
        let head = Request::from_parts(MetadataMap::from_headers(headers), extensions, ());
        // The first attempt opens in its own span, as gRFC A72 has it: its
        // pick and connection are its children.
        let attempt = match trace {
            Some(trace) => trace.start_attempt(0, 0, false),
            None => Span::none(), // coverage: unreachable (open always gets the trace start_trace made)
        };
        let stream = self
            .inner
            .call(path, head, self.max_decoding_message_size)
            .instrument(attempt)
            .await?;
        if let Some(trace) = trace.take() {
            stream.trace(trace);
        } // coverage: unreachable (`start_trace` always gives a trace (as line 122))
        Ok(stream)
    }

    /// The response headers, once they arrive. Their `grpc-encoding` must be
    /// one accepted, and sets the encoding of the response messages.
    async fn headers(&self, stream: &ClientStream) -> Result<MetadataMap, Status> {
        let headers = stream.headers().await?;
        // A response in an encoding we didn't accept is the server's error,
        // not ours: INTERNAL, as gRPC C++ and grpc-go fail it. (Only a
        // server answers UNIMPLEMENTED, with the encodings it accepts.)
        let encoding = CompressionEncoding::from_encoding_header(
            headers.as_ref(),
            self.accept_compression_encodings,
        )
        .map_err(|refused| stream.abort(Status::internal(refused.message())))?;
        stream.set_encoding(encoding);
        Ok(headers)
    }

    /// How `request`'s messages go out: its own compression, if it set
    /// one, else the client's.
    fn sender<M>(&self, request: &Request<M>) -> Sender {
        let encoding = match request.extensions().get::<CallCompression>() {
            None => self.send_compression_encoding,
            Some(CallCompression::Encoding(encoding)) => *encoding,
            Some(CallCompression::Level(level)) => level.pick(
                self.accept_compression_encodings
                    .with(self.send_compression_encoding),
            ),
        };
        Sender {
            limit: self.max_encoding_message_size,
            encoding,
        }
    }

    /// A unary call: one request message, one response message. The
    /// response's trailing metadata is in [`Response::trailers`], and also
    /// merged into its metadata, as tonic does.
    pub async fn unary<C: Codec>(
        &self,
        request: Request<C::Encode>,
        path: &str,
        mut codec: C,
    ) -> Result<Response<C::Decode>, Status> {
        let (mut trace, span) = start_trace(path, CallType::Unary);
        let result = async {
            // Encoded first: a message over the limit fails the call before
            // it reaches the server.
            let (request, message) = split(request);
            let sender = self.sender(&request);
            let bytes = sender.encode(
                &mut codec.encoder(),
                message,
                WriteOptions::new(),
                &mut BytesMut::new(),
            )?;
            let request = with_first_request(request, &bytes);
            let stream = self
                .open(path, request, CallType::Unary, sender, &mut trace)
                .await?;
            stream.expect_one_message();
            // A failed send means the call has ended; its status comes below.
            let _ = sender.send(&stream, bytes).await;
            stream.close_send();
            let headers = self.headers(&stream).await?;
            let decoder = &mut codec.decoder();
            let message = stream
                .single_message_with(|bytes| decode_message(decoder, bytes))
                .await?;
            Ok(single_response(headers, message, &stream))
        }
        .instrument(span)
        .await;
        end_trace(trace, result)
    }

    /// A client-streaming call: a stream of request messages, one response
    /// message. Trailers as for [`unary`](Grpc::unary). Each item is a
    /// message, or an [`Outgoing`] message with its
    /// [`WriteOptions`].
    pub async fn client_streaming<S, C>(
        &self,
        request: Request<S>,
        path: &str,
        mut codec: C,
    ) -> Result<Response<C::Decode>, Status>
    where
        S: Stream,
        S::Item: Into<Outgoing<C::Encode>>,
        C: Codec,
    {
        let (mut trace, span) = start_trace(path, CallType::ClientStreaming);
        let result = async {
            let (request, messages) = split(request);
            let sender = self.sender(&request);
            let stream = self
                .open(path, request, CallType::ClientStreaming, sender, &mut trace)
                .await?;
            stream.expect_one_message();
            // The response is read while the request is sent: the server may
            // answer, or fail the call, before the request ends. The response
            // ends the call, and the rest of the request is not sent.
            let mut decoder = codec.decoder();
            let mut receiving = pin!(async {
                let headers = self.headers(&stream).await?;
                let message = stream
                    .single_message_with(|bytes| decode_message(&mut decoder, bytes))
                    .await?;
                Ok(single_response(headers, message, &stream))
            });
            let mut sending = pin!(send_all(&stream, messages, &mut codec, sender));
            let mut sent = false;
            poll_fn(|cx| {
                if !sent {
                    sent = sending.as_mut().poll(cx).is_ready();
                }
                receiving.as_mut().poll(cx)
            })
            .await
        }
        .instrument(span)
        .await;
        end_trace(trace, result)
    }

    /// A server-streaming call: one request message, a stream of response
    /// messages. The trailers come from [`Streaming::trailers`] once the
    /// messages have ended.
    pub async fn server_streaming<C: Codec>(
        &self,
        request: Request<C::Encode>,
        path: &str,
        mut codec: C,
    ) -> Result<Response<Streaming<C::Decode>>, Status> {
        let (mut trace, span) = start_trace(path, CallType::ServerStreaming);
        let result = async {
            // Encoded first: a message over the limit fails the call before
            // it reaches the server.
            let (request, message) = split(request);
            let sender = self.sender(&request);
            let bytes = sender.encode(
                &mut codec.encoder(),
                message,
                WriteOptions::new(),
                &mut BytesMut::new(),
            )?;
            let request = with_first_request(request, &bytes);
            let stream = self
                .open(path, request, CallType::ServerStreaming, sender, &mut trace)
                .await?;
            let _ = sender.send(&stream, bytes).await;
            stream.close_send();
            let headers = self.headers(&stream).await?;
            let extensions = extensions_of(&stream);
            let streaming = response_streaming(Rc::new(stream), None, codec);
            Ok(Response::from_parts(headers, streaming, extensions))
        }
        .instrument(span)
        .await;
        end_trace(trace, result)
    }

    /// A bidirectional streaming call. The request stream is sent by a task
    /// of its own on this slot, which stops when the response stream is
    /// dropped. Each item is a message, or an [`Outgoing`] message with its
    /// [`WriteOptions`].
    pub async fn streaming<S, C>(
        &self,
        request: Request<S>,
        path: &str,
        codec: C,
    ) -> Result<Response<Streaming<C::Decode>>, Status>
    where
        S: Stream + 'static,
        S::Item: Into<Outgoing<C::Encode>>,
        C: Codec + Clone + 'static,
    {
        let (mut trace, span) = start_trace(path, CallType::BidiStreaming);
        let result = async {
            let (request, messages) = split(request);
            let sender = self.sender(&request);
            let stream = self
                .open(path, request, CallType::BidiStreaming, sender, &mut trace)
                .await?;
            let stream = Rc::new(stream);
            let send_task = {
                let stream = stream.clone();
                let mut codec = codec.clone();
                let task = async move { send_all(&stream, messages, &mut codec, sender).await };
                rt::spawn(task.instrument(Span::current()))
            };
            let headers = self.headers(&stream).await?;
            let extensions = extensions_of(&stream);
            let streaming = response_streaming(stream, Some(send_task), codec);
            Ok(Response::from_parts(headers, streaming, extensions))
        }
        .instrument(span)
        .await;
        end_trace(trace, result)
    }
}

/// A client call's span, and a handle to run the call in it.
fn start_trace(path: &str, call_type: CallType) -> (Option<CallTrace>, Span) {
    let trace = CallTrace::client(path, call_type);
    let span = trace.span().clone();
    (Some(trace), span)
}

/// Records the end of a call that failed before its stream took `trace`.
fn end_trace<T>(trace: Option<CallTrace>, result: Result<T, Status>) -> Result<T, Status> {
    if let (Some(mut trace), Err(status)) = (trace, &result) {
        trace.end(status);
    }
    result
}

/// `request`'s message, and the rest of it.
fn split<M>(request: Request<M>) -> (Request<()>, M) {
    let (metadata, extensions, message) = request.into_parts();
    (Request::from_parts(metadata, extensions, ()), message)
}

/// How request messages go out: their size limit and their encoding.
#[derive(Clone, Copy)]
struct Sender {
    limit: usize,
    encoding: Option<CompressionEncoding>,
}

impl Sender {
    /// `message` encoded, to be compressed as it is queued when the call has
    /// an encoding and `options` don't turn compression off.
    fn encode<E>(
        &self,
        encoder: &mut E,
        message: E::Item,
        options: WriteOptions,
        buf: &mut BytesMut,
    ) -> Result<ToSend, Status>
    where
        E: crate::codec::Encoder<Error = Status>,
    {
        let bytes = encode_message_in(encoder, message, usize::MAX, buf)?;
        // As gRPC's max_send_message_length: RESOURCE_EXHAUSTED.
        if bytes.len() > self.limit {
            return Err(Status::resource_exhausted(format!(
                "trying to send a message larger than the limit ({} vs. {} bytes)",
                bytes.len(),
                self.limit
            )));
        }
        Ok(match self.encoding {
            Some(encoding) if options.is_compression_enabled() => ToSend::Compress(bytes, encoding),
            _ => ToSend::Plain(bytes),
        })
    }

    /// Queues a message from `encode` on `stream`; it goes out with the
    /// next flush or `close_send`, or once the queue fills.
    async fn send(&self, stream: &ClientStream, message: ToSend) -> Result<(), Status> {
        stream.queue_message(message).await
    }
}

/// The extensions of a client call's response: the server it went to, and its certificates.
fn extensions_of(stream: &ClientStream) -> Extensions {
    let mut extensions = Extensions::new();
    if let Some(addr) = stream.remote_addr() {
        extensions.insert(RemoteAddr(addr));
    }
    #[cfg(feature = "tls")]
    if let Some(certs) = stream.peer_certs() {
        extensions.insert(crate::response::ServerCerts(certs));
    }
    extensions
}

/// The response of a call whose response isn't a stream: its trailers, without
/// the status, are its [`Response::trailers`], and, as tonic does, are merged
/// into its metadata too.
fn single_response<M>(mut metadata: MetadataMap, message: M, stream: &ClientStream) -> Response<M> {
    let trailers = stream
        .trailers()
        .map(|trailers| MetadataMap::from_headers(trailers.into_sanitized_headers()));
    if let Some(trailers) = &trailers {
        metadata.merge(trailers.clone());
    }
    let mut response = Response::from_parts(metadata, message, extensions_of(stream));
    if let Some(trailers) = trailers {
        response.set_trailers(trailers);
    }
    response
}

/// Sends every message of `messages` with its options, then ends the
/// request: after the stream's end, or right after a last message, with no
/// flush between so the end rides on its DATA frame. Stops early when the
/// call has ended; its status comes with the response. A message that fails
/// to encode ends the call with that error and resets the stream.
async fn send_all<S, C>(stream: &ClientStream, messages: S, codec: &mut C, sender: Sender)
where
    S: Stream,
    S::Item: Into<Outgoing<C::Encode>>,
    C: Codec,
{
    let mut messages = pin!(messages);
    let mut encoder = codec.encoder();
    let mut buf = BytesMut::new();
    loop {
        // Messages the stream has ready are queued together; when it has
        // none ready, what is queued goes out before waiting for more.
        let next = match poll_fn(|cx| Poll::Ready(messages.as_mut().poll_next(cx))).await {
            Poll::Ready(next) => next,
            Poll::Pending => {
                if stream.flush().await.is_err() {
                    break;
                }
                poll_fn(|cx| messages.as_mut().poll_next(cx)).await
            }
        };
        let Some(next) = next else {
            break;
        };
        let (message, options) = next.into().into_parts();
        let bytes = match sender.encode(&mut encoder, message, options, &mut buf) {
            Ok(bytes) => bytes,
            Err(status) => {
                // The call fails with the encode error (RESOURCE_EXHAUSTED
                // over the limit), as gRPC C++ fails it: the request must
                // not end cleanly without this message.
                stream.abort(status);
                return;
            }
        };
        if sender.send(stream, bytes).await.is_err() || options.is_last_message() {
            break;
        }
    }
    stream.close_send();
}

fn response_streaming<C: Codec>(
    stream: Rc<ClientStream>,
    sender: Option<rt::JoinHandle<()>>,
    mut codec: C,
) -> Streaming<C::Decode> {
    let deadline_timer = stream
        .deadline()
        .map(|d| Box::pin(rt::sleep_until(d)) as Pin<Box<dyn std::future::Future<Output = ()>>>);
    Streaming::new(
        Box::new(ResponseSource {
            stream,
            sender,
            deadline_timer,
        }),
        codec.decoder(),
    )
}

mod first_request;

pub(crate) use self::first_request::FirstRequest;
use self::first_request::with_first_request;
