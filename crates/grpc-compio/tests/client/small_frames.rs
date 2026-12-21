//! A server-streaming response sent as a burst of small messages, one DATA
//! frame each, to a client with the smallest windows: h2 must not take the
//! burst for abuse and close the client's connection (the client side of
//! #152). grpc-compio's own server batches small messages into one DATA
//! frame, so a raw h2 server sends them, as other gRPC servers do.

use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::{Request, rt};
use http::{HeaderMap, Response};

use crate::common;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(bytes = "vec", tag = "1")]
    body: Vec<u8>,
}

type Codec = ProstCodec<Msg, Msg>;

/// How many messages each call gets, back to back.
const MESSAGES: usize = 200;

/// A raw h2 server that answers every call with `MESSAGES` messages of 28
/// bytes (30 on the wire after the field's tag and length, 35 with the
/// gRPC prefix), each its own DATA frame, then an OK status.
async fn burst_server() -> std::net::SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                while let Some(Ok((_request, mut respond))) = conn.accept().await {
                    let head = Response::builder()
                        .status(200)
                        .header("content-type", "application/grpc")
                        .body(())
                        .unwrap();
                    let mut send = respond.send_response(head, false).unwrap();
                    let message = prost::Message::encode_to_vec(&Msg { body: vec![7; 28] });
                    for _ in 0..MESSAGES {
                        let _ = send.send_data(common::framed(&message), false);
                    }
                    let mut trailers = HeaderMap::new();
                    trailers.insert("grpc-status", "0".parse().unwrap());
                    let _ = send.send_trailers(trailers);
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

/// Reads every message of one call, sleeping `pause` after each, and
/// returns how many came.
async fn read_slowly(c: &Client<Channel>, pause: Duration) -> usize {
    let mut replies = c
        .server_streaming(
            Request::new(Msg::default()),
            "/test.Burst/Get",
            Codec::default(),
        )
        .await
        .expect("the call opens")
        .into_inner();
    let mut read = 0;
    while replies
        .message()
        .await
        .expect("every message arrives")
        .is_some()
    {
        read += 1;
        rt::sleep(pause).await;
    }
    read
}

/// The client's windows as small as HTTP/2 allows by default: h2's own
/// small-frame budget is smallest then (32,767 bytes), and 200 frames of 35
/// bytes would spend it.
#[test]
fn a_burst_of_small_response_messages_keeps_the_client_connection() {
    rt::test(|| async {
        let addr = burst_server().await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535)
            .connect_lazy();
        let c = Client::new(channel);
        // Read slowly, and at once: the burst arrives either way.
        assert_eq!(read_slowly(&c, Duration::from_millis(10)).await, MESSAGES);
        assert_eq!(read_slowly(&c, Duration::ZERO).await, MESSAGES);
        // The same connection served both.
        assert!(c.inner().is_connected());
    });
}
