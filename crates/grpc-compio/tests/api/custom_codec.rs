//! A codec of our own, not protobuf, carried end to end: the client and the
//! server both use it, and a message it can't decode fails the call. Runs on
//! compio and under the deterministic runtime.

use crate::common;

use std::marker::PhantomData;

use bytes::{Buf, BufMut, Bytes};
use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, Response, Status};

/// Messages are UTF-8 text, or raw bytes; text that isn't UTF-8 fails to
/// decode.
trait Message: Sized + 'static {
    fn write(self, dst: &mut EncodeBuf<'_>);
    fn read(bytes: Bytes) -> Result<Self, Status>;
}

impl Message for String {
    fn write(self, dst: &mut EncodeBuf<'_>) {
        dst.put_slice(self.as_bytes());
    }

    fn read(bytes: Bytes) -> Result<Self, Status> {
        String::from_utf8(bytes.to_vec())
            .map_err(|e| Status::internal(format!("the message isn't UTF-8: {e}")))
    }
}

impl Message for Bytes {
    fn write(self, dst: &mut EncodeBuf<'_>) {
        dst.put_slice(&self);
    }

    fn read(bytes: Bytes) -> Result<Self, Status> {
        Ok(bytes)
    }
}

/// Sends `E` and receives `D`.
struct PlainCodec<E, D>(PhantomData<(E, D)>);

impl<E, D> Default for PlainCodec<E, D> {
    fn default() -> Self {
        PlainCodec(PhantomData)
    }
}

impl<E, D> Clone for PlainCodec<E, D> {
    fn clone(&self) -> Self {
        Self::default()
    }
}

struct PlainEncoder<E>(PhantomData<E>);
struct PlainDecoder<D>(PhantomData<D>);

impl<E: Message> Encoder for PlainEncoder<E> {
    type Item = E;
    type Error = Status;

    fn encode(&mut self, item: E, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        item.write(dst);
        Ok(())
    }
}

impl<D: Message> Decoder for PlainDecoder<D> {
    type Item = D;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<D>, Status> {
        let bytes = src.copy_to_bytes(src.remaining());
        D::read(bytes).map(Some)
    }
}

impl<E: Message, D: Message> Codec for PlainCodec<E, D> {
    type Encode = E;
    type Decode = D;
    type Encoder = PlainEncoder<E>;
    type Decoder = PlainDecoder<D>;

    fn encoder(&mut self) -> PlainEncoder<E> {
        PlainEncoder(PhantomData)
    }

    fn decoder(&mut self) -> PlainDecoder<D> {
        PlainDecoder(PhantomData)
    }
}

type Text = PlainCodec<String, String>;

#[derive(Clone)]
struct Words;

impl NamedService for Words {
    const NAME: &'static str = "test.Words";
}

impl Service for Words {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Text::default());
        match call.method() {
            "/test.Words/Shout" => {
                grpc.unary(call, |req| async move {
                    Ok(Response::new(req.into_inner().to_uppercase()))
                })
                .await
            }
            "/test.Words/Reverse" => {
                grpc.streaming(call, |req| async move {
                    let words = req.into_inner();
                    Ok(Response::new(
                        words.map(|w| w.map(|w| w.chars().rev().collect::<String>())),
                    ))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

fn client(addr: std::net::SocketAddr) -> Client<grpc_compio::client::Channel> {
    Client::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy(),
    )
}

#[test]
fn a_custom_codec_carries_unary_and_streaming_calls() {
    rt::test(|| async {
        let server = start(Words, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .unary(
                Request::new("héllo, wörld".to_string()),
                "/test.Words/Shout",
                Text::default(),
            )
            .await
            .unwrap();
        assert_eq!(resp.into_inner(), "HÉLLO, WÖRLD");
        // An empty message is a message too.
        let resp = c
            .unary(
                Request::new(String::new()),
                "/test.Words/Shout",
                Text::default(),
            )
            .await
            .unwrap();
        assert_eq!(resp.into_inner(), "");

        let words = ["one", "two", "three"].map(String::from);
        let resp = c
            .streaming(
                Request::new(futures_util::stream::iter(words)),
                "/test.Words/Reverse",
                Text::default(),
            )
            .await
            .unwrap();
        let got: Vec<String> = resp.into_inner().map(|w| w.unwrap()).collect().await;
        assert_eq!(got, ["eno", "owt", "eerht"]);
        server.shutdown().await;
    });
}

#[test]
fn a_message_the_codec_cant_decode_fails_the_call() {
    rt::test(|| async {
        let server = start(Words, Server::builder()).await;
        let c = client(server.addr);
        let err = c
            .unary(
                Request::new(Bytes::from_static(&[0xff, 0xfe, 0x00])),
                "/test.Words/Shout",
                PlainCodec::<Bytes, String>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Internal, "{err:?}");
        assert!(err.message().contains("UTF-8"), "{err:?}");
        server.shutdown().await;
    });
}
