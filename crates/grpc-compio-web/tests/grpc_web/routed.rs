//! grpc-web to slots that route by key: in a `shard-id` header, or, without
//! one, in the request message, which the accepting slot reads (translated,
//! binary or text) before routing. Over HTTP/2 the call is handed to the
//! slot that owns its key; over HTTP/1.1 it is relayed there.

use std::sync::{Arc, Mutex};

use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::{Slots, SlotsHandle};

use super::*;

/// Key `k` lives on slot `k % 2`; keys from 100 on are placed only when
/// asked (`resolve`).
#[derive(Clone)]
struct Modulo;

impl Placement for Modulo {
    fn lookup(&self, key: RouteKey) -> Lookup {
        if key.get() >= 100 {
            return Lookup::Miss;
        }
        Lookup::Slot(SlotId::new((key.get() % 2) as u32))
    }

    fn resolve(
        &self,
        key: RouteKey,
        _req: &RouteRequest<'_>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<SlotId>>>> {
        let owner = SlotId::new((key.get() % 2) as u32);
        Box::pin(async move { Some(owner) })
    }
}

/// The key is the `shard-id` header, else the value of the first message.
fn by_key(req: &RouteRequest<'_>) -> Route {
    if let Some(id) = req.metadata().get("shard-id") {
        return match id.to_str().ok().and_then(|id| id.parse::<u64>().ok()) {
            Some(id) => Route::Key(RouteKey::from(id)),
            None => Route::Reject(Status::invalid_argument("bad shard-id")),
        };
    }
    match req.message() {
        None => Route::ReadMessage,
        Some(bytes) => match Num::decode(bytes) {
            Ok(num) => Route::Key(RouteKey::from(num.value as u64)),
            Err(_) => Route::Reject(Status::invalid_argument("not a Num")),
        },
    }
}

/// Two slots, each on a port of its own, serving grpc-web over HTTP/1.1 and
/// HTTP/2; their ports, by slot.
async fn start_routed() -> (Vec<SocketAddr>, SlotsHandle) {
    start_routed_with(|server| server).await
}

/// As [`start_routed`], with `configure` applied to each server first.
async fn start_routed_with(configure: fn(Server) -> Server) -> (Vec<SocketAddr>, SlotsHandle) {
    let (sender, bound) = std::sync::mpsc::channel();
    let sender = Arc::new(Mutex::new(sender));
    let slots = Slots::new("web", 2)
        .add_server(move |slot| {
            let sender = sender.clone();
            async move {
                let any = "127.0.0.1:0".parse().unwrap();
                let listener = Listener::bind(any, ListenerOptions::new()).await?;
                let addr = listener.local_addr()?;
                sender.lock().unwrap().send((slot.id().get(), addr))?;
                let server = configure(Server::builder())
                    .accept_http1(true)
                    .http_adapter(GrpcWebLayer::new())
                    .route_by(Modulo, by_key)
                    .add_service(Echo);
                Ok::<_, grpc_compio::BoxError>(server.listener(listener))
            }
        })
        .serve();
    slots.ready().await.unwrap();
    let mut addrs: Vec<(u32, SocketAddr)> = bound.try_iter().collect();
    addrs.sort_unstable();
    (addrs.into_iter().map(|(_, addr)| addr).collect(), slots)
}

const KINDS: [(bool, &str); 2] = [
    (false, "application/grpc-web"),
    (true, "application/grpc-web-text"),
];

#[test]
fn grpc_web_over_http2_routes_by_the_message() {
    rt::test(|| async {
        let (addrs, slots) = start_routed().await;
        // Every call reaches slot 0, for keys of both slots.
        let io = rt::TcpStream::connect(addrs[0]).await.unwrap();
        let (h2, conn) = h2::client::handshake(io).await.unwrap();
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();
        let mut h2 = h2.ready().await.unwrap();
        for value in [2, 3] {
            for (text, content_type) in KINDS {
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

#[test]
fn grpc_web_over_http1_is_relayed_to_the_owner_slot() {
    rt::test(|| async {
        let (addrs, slots) = start_routed().await;
        // One keep-alive connection to slot 0, for keys of both slots.
        let mut h1 = H1::connect(addrs[0]).await;
        for value in [2, 3] {
            for (text, content_type) in KINDS {
                // The key in the message, then in a header (the message
                // then names the other slot, and the header wins).
                let header = format!("shard-id: {}\r\n", value);
                for (extra, sent) in [("", value), (header.as_str(), value + 1)] {
                    let body = web_body(sent, text);
                    h1.send(&web_request("/test.Echo/Echo", content_type, &body, extra))
                        .await;
                    let response = h1.response().await;
                    assert_eq!(response.status, 200);
                    let owner = response.header("compio-owner-slot");
                    assert_eq!(
                        owner,
                        Some((value % 2).to_string().as_str()),
                        "{content_type}"
                    );
                    let web = parse_web(&response.body, text);
                    assert_eq!(web.messages, [sent], "the handler read the message");
                    assert_eq!(web.trailer("grpc-status"), Some("0"));
                }
            }
        }
        slots.shutdown();
        slots.await.unwrap();
    });
}

#[test]
fn an_http1_message_that_arrives_late_is_waited_for() {
    rt::test(|| async {
        let (addrs, slots) = start_routed().await;
        let mut h1 = H1::connect(addrs[0]).await;
        // The head first; the body, the key of slot 1, a moment later.
        let body = web_body(5, false);
        h1.send(&web_head(
            "/test.Echo/Echo",
            body.len(),
            "X-Grpc-Web: 1\r\n",
        ))
        .await;
        rt::sleep(Duration::from_millis(50)).await;
        h1.send(&body).await;
        let response = h1.response().await;
        assert_eq!(response.header("compio-owner-slot"), Some("1"));
        assert_eq!(parse_web(&response.body, false).messages, [5]);
        slots.shutdown();
        slots.await.unwrap();
    });
}

#[test]
fn http1_calls_the_router_reads_nothing_for_end_as_any_would() {
    rt::test(|| async {
        let (addrs, slots) = start_routed().await;
        // No service serves the path: Unimplemented, nothing read.
        let mut h1 = H1::connect(addrs[0]).await;
        let body = web_body(3, false);
        h1.send(&web_request(
            "/test.Nope/Echo",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let response = h1.response().await;
        let web = parse_web(&response.body, false);
        let status = web
            .trailer("grpc-status")
            .or(response.header("grpc-status"));
        assert_eq!(status, Some("12"));
        // An encoding the service doesn't take: refused before reading.
        let mut packed = H1::connect(addrs[0]).await;
        packed
            .send(&web_request(
                "/test.Echo/Echo",
                "application/grpc-web",
                &web_body(3, false),
                "grpc-encoding: gzip\r\n",
            ))
            .await;
        let response = packed.response().await;
        let web = parse_web(&response.body, false);
        let status = web
            .trailer("grpc-status")
            .or(response.header("grpc-status"));
        assert_eq!(status, Some("12"));
        // A client that leaves while the router waits for its message: the
        // slot serves on.
        let mut gone = H1::connect(addrs[0]).await;
        gone.send(&web_head("/test.Echo/Echo", 64, "X-Grpc-Web: 1\r\n"))
            .await;
        gone.send(&[0, 0]).await;
        rt::sleep(Duration::from_millis(50)).await;
        drop(gone);
        let mut again = H1::connect(addrs[0]).await;
        again
            .send(&web_request(
                "/test.Echo/Echo",
                "application/grpc-web",
                &web_body(3, false),
                "",
            ))
            .await;
        let response = again.response().await;
        assert_eq!(parse_web(&response.body, false).messages, [3]);
        slots.shutdown();
        slots.await.unwrap();
    });
}

/// A grpc-web body of one `Num` for `value`, padded with an unknown field of
/// `pad` bytes, which the handler skips.
fn padded_body(value: i64, pad: usize) -> Vec<u8> {
    use prost::encoding::{WireType, encode_key, encode_varint};

    let mut message = Num { value }.encode_to_vec();
    encode_key(15, WireType::LengthDelimited, &mut message);
    encode_varint(pad as u64, &mut message);
    message.resize(message.len() + pad, 0);
    let mut framed = vec![0u8];
    framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
    framed.extend_from_slice(&message);
    framed
}

fn budget(server: Server) -> Server {
    server.load_shed(grpc_compio::server::LoadShed::new().max_buffered_bytes(1536 * 1024))
}

#[test]
fn a_large_http1_body_is_relayed_to_a_slow_owner_as_it_reads() {
    rt::test(|| async {
        let (addrs, slots) = start_routed_with(budget).await;
        // 1 MiB for slot 1, keyed by header so the body streams through the
        // relay, to a handler that reads nothing for 300 ms: slot 0
        // reads at most a window ahead of it, counted on its budget.
        let mut h1 = H1::connect(addrs[0]).await;
        let body = padded_body(3, 1 << 20);
        let late = async {
            h1.send(&web_request(
                "/test.Echo/Late",
                "application/grpc-web",
                &body,
                "shard-id: 3\r\n",
            ))
            .await;
            h1.response().await
        };
        // Meanwhile slot 1 takes a 600 KiB call of its own: it fits beside
        // the waiting call only if no more than a window of its 1 MiB was
        // read ahead of its handler.
        let meanwhile = async {
            rt::sleep(Duration::from_millis(100)).await;
            let mut other = H1::connect(addrs[1]).await;
            other
                .send(&web_request(
                    "/test.Echo/Echo",
                    "application/grpc-web",
                    &padded_body(5, 600 * 1024),
                    "",
                ))
                .await;
            other.response().await
        };
        let (late, meanwhile) = futures_util::join!(late, meanwhile);
        assert_eq!(late.header("compio-owner-slot"), Some("1"));
        assert_eq!(
            parse_web(&late.body, false).messages,
            [3],
            "the body arrived whole"
        );
        assert_eq!(parse_web(&meanwhile.body, false).messages, [5]);
        slots.shutdown();
        slots.await.unwrap();
    });
}

#[test]
fn an_http1_key_the_placement_resolves_is_relayed_once_placed() {
    rt::test(|| async {
        let (addrs, slots) = start_routed().await;
        let mut h1 = H1::connect(addrs[0]).await;
        // Key 103 isn't in the table: the placement resolves it to slot 1.
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(103, false),
            "",
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(response.header("compio-owner-slot"), Some("1"));
        assert_eq!(parse_web(&response.body, false).messages, [103]);
        slots.shutdown();
        slots.await.unwrap();
    });
}
