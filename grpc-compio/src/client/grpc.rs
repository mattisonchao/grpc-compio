//! The helper generated clients call to make each kind of call, as tonic's
//! `client::Grpc`.

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::rc::Rc;

use futures_core::Stream;
use http::Extensions;

use super::{ClientStream, GrpcService, ResponseSource};
use crate::codec::{
    Codec, DEFAULT_MAX_RECV_MESSAGE_SIZE, DEFAULT_MAX_SEND_MESSAGE_SIZE, Streaming, decode_message,
    encode_message,
};
use crate::{Request, Response, Status, rt};

/// Makes calls on `T` (a [`Channel`](super::Channel), or a channel wrapped
/// by an interceptor). Methods take `&self`, so one client can run many
/// calls at once.
#[derive(Debug, Clone)]
pub struct Grpc<T> {
    inner: T,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
}

impl<T: GrpcService> Grpc<T> {
    /// A client on `inner`, with tonic's default limits: 4 MiB to decode, no
    /// limit to encode.
    pub fn new(inner: T) -> Self {
        Grpc {
            inner,
            max_decoding_message_size: DEFAULT_MAX_RECV_MESSAGE_SIZE,
            max_encoding_message_size: DEFAULT_MAX_SEND_MESSAGE_SIZE,
        }
    }

    /// The largest response message accepted.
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

    async fn open<M>(&self, path: &str, request: Request<M>) -> Result<(ClientStream, M), Status> {
        let (metadata, extensions, message) = request.into_parts();
        let head = Request::from_parts(metadata, extensions, ());
        let stream = self
            .inner
            .call(path, head, self.max_decoding_message_size)
            .await?;
        Ok((stream, message))
    }

    /// A unary call: one request message, one response message.
    pub async fn unary<C: Codec>(
        &self,
        request: Request<C::Encode>,
        path: &str,
        mut codec: C,
    ) -> Result<Response<C::Decode>, Status> {
        let (stream, message) = self.open(path, request).await?;
        let bytes = encode_message(
            &mut codec.encoder(),
            message,
            self.max_encoding_message_size,
        )?;
        // A failed send means the call has ended; its status comes below.
        let _ = stream.send_message(bytes).await;
        stream.close_send();
        let headers = stream.headers().await?;
        let bytes = stream.single_message().await?;
        let message = decode_message(&mut codec.decoder(), bytes)?;
        Ok(Response::from_parts(headers, message, Extensions::new()))
    }

    /// A client-streaming call: a stream of request messages, one response
    /// message.
    pub async fn client_streaming<S, C>(
        &self,
        request: Request<S>,
        path: &str,
        mut codec: C,
    ) -> Result<Response<C::Decode>, Status>
    where
        S: Stream<Item = C::Encode>,
        C: Codec,
    {
        let (stream, messages) = self.open(path, request).await?;
        send_all(
            &stream,
            messages,
            &mut codec,
            self.max_encoding_message_size,
        )
        .await;
        let headers = stream.headers().await?;
        let bytes = stream.single_message().await?;
        let message = decode_message(&mut codec.decoder(), bytes)?;
        Ok(Response::from_parts(headers, message, Extensions::new()))
    }

    /// A server-streaming call: one request message, a stream of response
    /// messages.
    pub async fn server_streaming<C: Codec>(
        &self,
        request: Request<C::Encode>,
        path: &str,
        mut codec: C,
    ) -> Result<Response<Streaming<C::Decode>>, Status> {
        let (stream, message) = self.open(path, request).await?;
        let bytes = encode_message(
            &mut codec.encoder(),
            message,
            self.max_encoding_message_size,
        )?;
        let _ = stream.send_message(bytes).await;
        stream.close_send();
        let headers = stream.headers().await?;
        let streaming = response_streaming(Rc::new(stream), None, codec);
        Ok(Response::from_parts(headers, streaming, Extensions::new()))
    }

    /// A bidirectional streaming call. The request stream is sent by a task
    /// of its own on this core, which stops when the response stream is
    /// dropped.
    pub async fn streaming<S, C>(
        &self,
        request: Request<S>,
        path: &str,
        codec: C,
    ) -> Result<Response<Streaming<C::Decode>>, Status>
    where
        S: Stream<Item = C::Encode> + 'static,
        C: Codec + Clone + 'static,
    {
        let (stream, messages) = self.open(path, request).await?;
        let stream = Rc::new(stream);
        let sender = {
            let stream = stream.clone();
            let mut codec = codec.clone();
            let limit = self.max_encoding_message_size;
            rt::spawn(async move { send_all(&stream, messages, &mut codec, limit).await })
        };
        let headers = stream.headers().await?;
        let streaming = response_streaming(stream, Some(sender), codec);
        Ok(Response::from_parts(headers, streaming, Extensions::new()))
    }
}

/// Sends every message of `messages`, then ends the request. Stops early
/// when the call has ended; its status comes with the response.
async fn send_all<S, C>(stream: &ClientStream, messages: S, codec: &mut C, limit: usize)
where
    S: Stream<Item = C::Encode>,
    C: Codec,
{
    let mut messages = pin!(messages);
    let mut encoder = codec.encoder();
    while let Some(message) = poll_fn(|cx| messages.as_mut().poll_next(cx)).await {
        let Ok(bytes) = encode_message(&mut encoder, message, limit) else {
            break;
        };
        if stream.send_message(bytes).await.is_err() {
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
            _sender: sender,
            deadline_timer,
        }),
        codec.decoder(),
    )
}
