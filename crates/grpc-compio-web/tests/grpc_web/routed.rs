//! grpc-web over HTTP/2 to slots that route by the request message: the
//! accepting slot reads the translated message, binary or text, and the
//! call runs on the slot that owns its key.

use std::sync::Arc;

use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::Slots;

use super::*;

/// Key `k` lives on slot `k % 2`.
#[derive(Clone)]
struct Modulo;

impl Placement for Modulo {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Slot(SlotId::new((key.get() % 2) as u32))
    }
}

/// The key is the value of the first message.
fn by_message(req: &RouteRequest<'_>) -> Route {
    match req.message() {
        None => Route::ReadMessage,
        Some(bytes) => match Num::decode(bytes) {
            Ok(num) => Route::Key(RouteKey::from(num.value as u64)),
            Err(_) => Route::Reject(Status::invalid_argument("not a Num")),
        },
    }
}

#[test]
fn grpc_web_calls_route_by_their_message() {
    rt::test(|| async {
        let (sender, bound) = std::sync::mpsc::channel();
        let sender = Arc::new(std::sync::Mutex::new(sender));
        let slots = Slots::new("web", 2)
            .add_server(move |slot| {
                let sender = sender.clone();
                async move {
                    let any = "127.0.0.1:0".parse().unwrap();
                    let listener = Listener::bind(any, ListenerOptions::new()).await?;
                    let addr = listener.local_addr()?;
                    sender.lock().unwrap().send((slot.id().get(), addr))?;
                    let server = Server::builder()
                        .http_adapter(GrpcWebLayer::new())
                        .route_by(Modulo, by_message)
                        .add_service(Echo);
                    Ok::<_, grpc_compio::BoxError>(server.listener(listener))
                }
            })
            .serve();
        slots.ready().await.unwrap();
        let mut addrs: Vec<(u32, SocketAddr)> = bound.try_iter().collect();
        addrs.sort_unstable();
        // Every call reaches slot 0, for keys of both slots.
        let io = rt::TcpStream::connect(addrs[0].1).await.unwrap();
        let (h2, conn) = h2::client::handshake(io).await.unwrap();
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();
        let mut h2 = h2.ready().await.unwrap();
        for value in [2, 3] {
            for (text, content_type) in [
                (false, "application/grpc-web"),
                (true, "application/grpc-web-text"),
            ] {
                let request = http::Request::post("http://web/test.Echo/Echo")
                    .header("content-type", content_type)
                    .body(())
                    .unwrap();
                let (response, mut send) = h2.send_request(request, false).unwrap();
                send.send_data(Bytes::from(web_body(value, text)), true)
                    .unwrap();
                let response = response.await.unwrap();
                // The response names the slot that owns the key.
                let owner = response.headers()["compio-owner-slot"].to_str().unwrap();
                assert_eq!(owner, (value % 2).to_string(), "{content_type}");
                let mut body = response.into_body();
                let mut bytes = BytesMut::new();
                while let Some(data) = body.data().await {
                    let data = data.unwrap();
                    let _ = body.flow_control().release_capacity(data.len());
                    bytes.put_slice(&data);
                }
                let web = parse_web(&bytes, text);
                assert_eq!(web.messages, [value], "the handler read the message");
                assert_eq!(web.trailer("grpc-status"), Some("0"));
                h2 = h2.ready().await.unwrap();
            }
        }
        slots.shutdown();
        slots.await.unwrap();
    });
}
