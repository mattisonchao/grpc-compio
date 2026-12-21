//! A response that waits on what the client allows: its flow-control window
//! (a response bigger than the window waits for WINDOW_UPDATEs), and its
//! header list limit (response metadata over it ends the call Trailers-Only
//! while the handler still runs, #184). Raw h2 client.

use crate::common;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::Server;
use grpc_compio::{Code, Status, rt};

/// An h2 client to `addr` built by `builder`, its connection driven.
async fn client_with(
    addr: std::net::SocketAddr,
    builder: &h2::client::Builder,
) -> h2::client::SendRequest<Bytes> {
    let io = rt::TcpStream::connect(addr).await.unwrap();
    let (h2, conn) = builder.handshake(io).await.unwrap();
    rt::spawn(async move {
        let _ = conn.await;
    })
    .detach();
    h2
}

/// Eight messages of 1,019 bytes (1,024 framed) to a client whose stream
/// window is 1,024: each fills the window, so the server waits for the
/// client's WINDOW_UPDATE before the next, and all arrive.
#[test]
fn a_response_bigger_than_the_clients_window_waits_for_it() {
    rt::test(|| async {
        let service = script(|mut call| async move {
            for i in 0..8u64 {
                if let Err(status) = call.responses.send_message(random(1019, i)).await {
                    return status;
                }
            }
            Status::ok("")
        });
        let server = start(service, Server::builder()).await;
        let mut builder = h2::client::Builder::new();
        builder.initial_window_size(1024);
        let h2 = client_with(server.addr, &builder).await;
        let (response, mut tx) = open(&h2, request(&path("stream"), &[])).await;
        tx.send_data(framed(b""), true).unwrap();
        let answer = read_answer(response).await;
        assert_eq!(answer.code(), Code::Ok);
        let messages = answer.messages();
        assert_eq!(messages.len(), 8);
        for (i, message) in messages.iter().enumerate() {
            assert_eq!(*message, random(1019, i as u64));
        }
        drop(h2);
        server.shutdown().await;
    });
}

/// A handler sets response metadata over the client's
/// SETTINGS_MAX_HEADER_LIST_SIZE, sends a message, and goes on running:
/// the headers can't go out, so the call ends Trailers-Only with
/// RESOURCE_EXHAUSTED at once, and the handler is dropped.
#[test]
fn a_handler_whose_headers_were_refused_is_dropped() {
    rt::test(|| async {
        let seen = Seen::default();
        let service = script({
            let seen = seen.clone();
            move |mut call| {
                let guard = seen.start(&call);
                async move {
                    let mut md = MetadataMap::new();
                    md.insert("x-big", "v".repeat(3000).parse().unwrap());
                    call.responses.set_metadata(md);
                    let _ = call
                        .responses
                        .send_message(Bytes::from_static(b"one"))
                        .await;
                    forever().await;
                    guard.finish(Status::ok(""))
                }
            }
        });
        let server = start(service, Server::builder()).await;
        let mut builder = h2::client::Builder::new();
        builder.max_header_list_size(2048);
        let h2 = client_with(server.addr, &builder).await;
        let (response, _tx) = open(&h2, request(&path("stream"), &[])).await;
        // The request stays open: the call notices its stream gone through
        // poll_reset, not through the request's end.
        let answer = read_answer(response).await;
        assert!(answer.trailers.is_none(), "Trailers-Only");
        assert_eq!(answer.code(), Code::ResourceExhausted);
        assert!(answer.headers.get("x-big").is_none());
        assert_eq!(seen.ended().await, End::Cancelled);
        drop(h2);
        server.shutdown().await;
    });
}
