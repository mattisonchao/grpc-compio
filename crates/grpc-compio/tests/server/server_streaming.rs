//! Streaming calls and per-stream flow control on the server, with a raw h2
//! client. Runs on compio and under the deterministic runtime.

use crate::common;

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use common::*;
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
    #[prost(bytes = "vec", tag = "2")]
    pad: Vec<u8>,
}

fn num(value: i64) -> Num {
    Num {
        value,
        pad: Vec::new(),
    }
}

/// What the `Hold` handler saw: bytes buffered after waiting, messages read.
#[derive(Clone, Default)]
struct Seen {
    buffered: Rc<Cell<usize>>,
    read: Rc<Cell<usize>>,
}

#[derive(Clone, Default)]
struct Stream {
    seen: Seen,
}

impl NamedService for Stream {
    const NAME: &'static str = "test.Stream";
}

type Codec = ProstCodec<Num, Num>;

fn iter(
    items: Vec<Result<Num, Status>>,
) -> futures_util::stream::Iter<std::vec::IntoIter<Result<Num, Status>>> {
    futures_util::stream::iter(items)
}

impl Service for Stream {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.method() {
            // Sums the request values.
            "/test.Stream/Sum" => {
                grpc.client_streaming(call, |req| async move {
                    let mut stream: Streaming<Num> = req.into_inner();
                    let mut sum = 0;
                    while let Some(n) = stream.message().await? {
                        sum += n.value;
                    }
                    Ok(Response::new(num(sum)))
                })
                .await
            }
            // Counts 0..n, failing at `n` if n is negative.
            "/test.Stream/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let mut items: Vec<Result<Num, Status>> =
                        (0..n.abs()).map(|i| Ok(num(i))).collect();
                    if n < 0 {
                        items.push(Err(Status::aborted("stopped at the end")));
                    }
                    Ok(Response::new(iter(items)))
                })
                .await
            }
            // Echoes each message, doubled, as it arrives.
            "/test.Stream/Echo" => {
                grpc.streaming(call, |req| async move {
                    let stream = req.into_inner();
                    let doubled =
                        futures_util::StreamExt::map(stream, |n| n.map(|n| num(n.value * 2)));
                    Ok(Response::new(doubled))
                })
                .await
            }
            // Reads nothing for a while, records what is buffered, then
            // drains and answers with the count.
            "/test.Stream/Hold" => {
                let seen = self.seen.clone();
                grpc.client_streaming(call, |req| async move {
                    let mut stream: Streaming<Num> = req.into_inner();
                    rt::sleep(Duration::from_millis(300)).await;
                    seen.buffered.set(stream.buffered_bytes());
                    let mut read = 0;
                    while stream.message().await?.is_some() {
                        read += 1;
                    }
                    seen.read.set(read);
                    Ok(Response::new(num(read as i64)))
                })
                .await
            }
            "/test.Stream/Unary" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            _ => Status::unimplemented(""),
        }
    }
}

fn many(nums: impl IntoIterator<Item = Num>) -> Bytes {
    let mut out = BytesMut::new();
    for n in nums {
        out.put(framed_msg(&n));
    }
    out.freeze()
}

#[test]
fn client_streaming_sums() {
    rt::test(|| async {
        let server = start(Stream::default(), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(
            &mut h2,
            request("/test.Stream/Sum", &[]),
            many((1..=100).map(num)),
        )
        .await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.decoded::<Num>()[0].value, 5050);
        // No messages at all is a valid client stream.
        let a = call(&mut h2, request("/test.Stream/Sum", &[]), Bytes::new()).await;
        assert_eq!(a.decoded::<Num>()[0].value, 0);
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_counts_and_fails_at_the_end() {
    rt::test(|| async {
        let server = start(Stream::default(), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(
            &mut h2,
            request("/test.Stream/Count", &[]),
            framed_msg(&num(5)),
        )
        .await;
        assert_eq!(a.code(), Code::Ok);
        let got: Vec<i64> = a.decoded::<Num>().iter().map(|n| n.value).collect();
        assert_eq!(got, [0, 1, 2, 3, 4]);
        let a = call(
            &mut h2,
            request("/test.Stream/Count", &[]),
            framed_msg(&num(-3)),
        )
        .await;
        assert_eq!(a.decoded::<Num>().len(), 3);
        assert_eq!(a.code(), Code::Aborted);
        assert!(
            a.trailers.is_some(),
            "status after messages goes in trailers"
        );
        // Zero messages, then OK: the headers went out when the handler
        // returned its stream, so the status comes in trailers.
        let a = call(
            &mut h2,
            request("/test.Stream/Count", &[]),
            framed_msg(&num(0)),
        )
        .await;
        assert_eq!(a.code(), Code::Ok);
        assert!(a.trailers.is_some());
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn bidi_ping_pong() {
    rt::test(|| async {
        let server = start(Stream::default(), Server::builder()).await;
        let h2 = connect(server.addr).await;
        let mut send = h2.clone().ready().await.unwrap();
        let (response, mut tx) = send
            .send_request(request("/test.Stream/Echo", &[]), false)
            .unwrap();
        // The server sends its headers with its first message, so send one
        // before waiting for them.
        tx.send_data(framed_msg(&num(1)), false).unwrap();
        let response = response.await.unwrap();
        let mut body = response.into_body();
        for i in 1..=20 {
            if i > 1 {
                tx.send_data(framed_msg(&num(i)), false).unwrap();
            }
            // Wait for this message's echo before sending the next.
            let mut got = BytesMut::new();
            while got.len() < 5
                || got.len() < 5 + u32::from_be_bytes([got[1], got[2], got[3], got[4]]) as usize
            {
                let chunk = body.data().await.unwrap().unwrap();
                let _ = body.flow_control().release_capacity(chunk.len());
                got.put(chunk);
            }
            let n: Num = prost::Message::decode(&got[5..]).unwrap();
            assert_eq!(n.value, i * 2);
        }
        tx.send_data(Bytes::new(), true).unwrap();
        assert!(body.data().await.is_none());
        let trailers = body.trailers().await.unwrap().unwrap();
        assert_eq!(Status::from_header_map(&trailers).unwrap().code(), Code::Ok);
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn held_stream_does_not_block_other_calls() {
    rt::test(|| async {
        let service = Stream::default();
        let seen = service.seen.clone();
        let window = 64 * 1024;
        let server_cfg = Server::builder()
            .initial_stream_window_size(window)
            .initial_connection_window_size(16 * window);
        let server = start(service, server_cfg).await;
        let h2 = connect(server.addr).await;

        // Start a call whose handler doesn't read for 300 ms, and push 1 MiB
        // at it from its own task.
        let mut send = h2.clone().ready().await.unwrap();
        let (held_response, mut tx) = send
            .send_request(request("/test.Stream/Hold", &[]), false)
            .unwrap();
        let messages = 256;
        let pusher = rt::spawn(async move {
            for i in 0..messages {
                let msg = framed_msg(&Num {
                    value: i,
                    pad: vec![7; 4096],
                });
                tx.reserve_capacity(msg.len());
                std::future::poll_fn(|cx| tx.poll_capacity(cx)).await;
                tx.send_data(msg, false).unwrap();
            }
            tx.send_data(Bytes::new(), true).unwrap();
        });

        // Meanwhile, a unary call on the same connection completes.
        rt::sleep(Duration::from_millis(50)).await;
        let mut h2b = h2.clone();
        let a = call(
            &mut h2b,
            request("/test.Stream/Unary", &[]),
            framed_msg(&num(9)),
        )
        .await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.decoded::<Num>()[0].value, 9);

        // The held call finishes once the handler reads.
        let a = read_answer(held_response).await;
        pusher.await.unwrap();
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.decoded::<Num>()[0].value, messages);
        assert_eq!(seen.read.get(), messages as usize);
        // While held, the server buffered at most about one stream window.
        let buffered = seen.buffered.get();
        assert!(
            buffered <= window as usize + 16 * 1024,
            "buffered {buffered} bytes"
        );
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn message_larger_than_the_window_arrives() {
    rt::test(|| async {
        let window = 64 * 1024;
        let server_cfg = Server::builder()
            .initial_stream_window_size(window)
            .initial_connection_window_size(window);
        let server = start(Stream::default(), server_cfg).await;
        let mut h2 = connect(server.addr).await;
        let big = Num {
            value: 1,
            pad: vec![1; 1024 * 1024],
        };
        let mut send = h2.clone().ready().await.unwrap();
        let (response, mut tx) = send
            .send_request(request("/test.Stream/Sum", &[]), false)
            .unwrap();
        let msg = framed_msg(&big);
        let mut rest = msg;
        while !rest.is_empty() {
            tx.reserve_capacity(rest.len());
            let n = std::future::poll_fn(|cx| tx.poll_capacity(cx))
                .await
                .unwrap()
                .unwrap();
            let n = n.min(rest.len());
            tx.send_data(rest.split_to(n), false).unwrap();
        }
        tx.send_data(Bytes::new(), true).unwrap();
        let a = read_answer(response).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.decoded::<Num>()[0].value, 1);
        let _ = &mut h2;
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn many_tiny_frames_on_a_held_stream_keep_the_connection() {
    rt::test(|| async {
        let server = start(Stream::default(), Server::builder()).await;
        let h2 = connect(server.addr).await;
        let mut send = h2.clone().ready().await.unwrap();
        let (held, mut tx) = send
            .send_request(request("/test.Stream/Hold", &[]), false)
            .unwrap();
        // 2000 one-byte DATA frames: each message is split into its bytes.
        let msgs = many((0..100).map(num));
        for b in msgs.iter() {
            tx.send_data(Bytes::copy_from_slice(&[*b]), false).unwrap();
        }
        tx.send_data(Bytes::new(), true).unwrap();
        let mut h2b = h2.clone();
        let a = call(
            &mut h2b,
            request("/test.Stream/Unary", &[]),
            framed_msg(&num(1)),
        )
        .await;
        assert_eq!(a.code(), Code::Ok, "the connection survives");
        let a = read_answer(held).await;
        assert_eq!(a.decoded::<Num>()[0].value, 100);
        drop(h2);
        server.shutdown().await;
    });
}
