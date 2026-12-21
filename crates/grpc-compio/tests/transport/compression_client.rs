//! The client's compression: against grpc-compio's server in each encoding and
//! call kind, and against a raw h2 server that checks or sends each message's
//! compressed flag. Includes the semantics of the four gRPC interop compression
//! cases.

#![cfg(all(feature = "gzip", feature = "deflate", feature = "zstd"))]

use crate::common;

use std::future::Future;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::rc::Rc;

use bytes::{BufMut, Bytes, BytesMut};
use common::*;
use futures_util::{StreamExt, stream};
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{CompressionEncoding, ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Request, Response, Status};
use prost::Message;

mod interop;
mod own_server;
mod raw_server;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

fn msg(text: &str) -> Msg {
    Msg { text: text.into() }
}

type Codec = ProstCodec<Msg, Msg>;

const ENCODINGS: [CompressionEncoding; 3] = [
    CompressionEncoding::Gzip,
    CompressionEncoding::Deflate,
    CompressionEncoding::Zstd,
];

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

fn gunzip(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(data)
        .read_to_end(&mut out)
        .unwrap();
    out
}

/// `message` after its prefix, with the compressed flag if `compressed`.
fn frame(compressed: bool, message: &[u8]) -> Bytes {
    let mut out = BytesMut::new();
    out.put_u8(compressed as u8);
    out.put_u32(message.len() as u32);
    out.put_slice(message);
    out.freeze()
}

/// The messages in `data`, with their compressed flags.
fn unframe(mut data: Bytes) -> Vec<(bool, Bytes)> {
    let mut out = Vec::new();
    while !data.is_empty() {
        let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
        out.push((data[0] == 1, data.slice(5..5 + len)));
        data = data.slice(5 + len..);
    }
    out
}

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

async fn collect(mut s: Streaming<Msg>) -> Result<Vec<String>, Status> {
    let mut out = Vec::new();
    while let Some(m) = s.message().await? {
        out.push(m.text);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// A raw h2 server: each request's head and flagged messages go to a handler,
// whose reply is sent as is.

struct Reply {
    headers: Vec<(&'static str, String)>,
    messages: Vec<(bool, Vec<u8>)>,
    status: Code,
    message: String,
}

impl Reply {
    fn ok(messages: Vec<(bool, Vec<u8>)>) -> Reply {
        Reply {
            headers: Vec::new(),
            messages,
            status: Code::Ok,
            message: String::new(),
        }
    }

    fn error(status: Code, message: &str) -> Reply {
        Reply {
            headers: Vec::new(),
            messages: Vec::new(),
            status,
            message: message.into(),
        }
    }

    fn header(mut self, name: &'static str, value: &str) -> Reply {
        self.headers.push((name, value.into()));
        self
    }
}

async fn raw_server<F, Fut>(handler: F) -> SocketAddr
where
    F: Fn(http::request::Parts, Vec<(bool, Bytes)>) -> Fut + 'static,
    Fut: Future<Output = Reply> + 'static,
{
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Rc::new(handler);
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            let handler = handler.clone();
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                while let Some(Ok((request, respond))) = conn.accept().await {
                    let handler = handler.clone();
                    rt::spawn(answer(request, respond, handler)).detach();
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

async fn answer<F, Fut>(
    request: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    handler: Rc<F>,
) where
    F: Fn(http::request::Parts, Vec<(bool, Bytes)>) -> Fut,
    Fut: Future<Output = Reply>,
{
    let (head, mut body) = request.into_parts();
    let mut data = BytesMut::new();
    while let Some(chunk) = body.data().await {
        let Ok(chunk) = chunk else { return };
        let _ = body.flow_control().release_capacity(chunk.len());
        data.put(chunk);
    }
    let reply = handler(head, unframe(data.freeze())).await;
    let mut response = http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc");
    for (name, value) in &reply.headers {
        response = response.header(*name, value);
    }
    let Ok(mut send) = respond.send_response(response.body(()).unwrap(), false) else {
        return;
    };
    for (compressed, m) in reply.messages {
        let _ = send.send_data(frame(compressed, &m), false);
    }
    let mut trailers = http::HeaderMap::new();
    let status = Status::new(reply.status, reply.message);
    status.add_header(&mut trailers).unwrap();
    let _ = send.send_trailers(trailers);
}
