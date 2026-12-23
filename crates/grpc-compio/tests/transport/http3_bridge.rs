//! HTTP/3 calls across a `ServerBridge`, and forwarded to another server
//! (`Server::remote_calls`): the slot that accepted the call keeps its
//! stream and relays it, as it does for a call handed to another slot.

use crate::certs;

use futures_util::stream;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::routing::{Lookup, Placement, RemoteTarget, Route, RouteKey, RouteRequest};
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Grpc, NamedService, RemoteCalls, Server, ServerBridge, Service, Slot,
};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers with `side`: `Where` its name, `Count` the number of messages a
/// client stream sent, `Repeat` the request's text three times.
struct Side {
    side: &'static str,
}

impl NamedService for Side {
    const NAME: &'static str = "b.Side";
}

impl Service for Side {
    async fn call(&self, call: Call) -> Status {
        let side = self.side;
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/b.Side/Where" => {
                grpc.unary(call, move |_req| async move {
                    Ok(Response::new(Msg { text: side.into() }))
                })
                .await
            }
            "/b.Side/Count" => {
                grpc.client_streaming(call, move |req: Request<Streaming<Msg>>| async move {
                    let mut messages = req.into_inner();
                    let mut n = 0;
                    while messages.message().await?.is_some() {
                        n += 1;
                    }
                    Ok(Response::new(Msg {
                        text: format!("{side} {n}"),
                    }))
                })
                .await
            }
            "/b.Side/Repeat" => {
                grpc.server_streaming(call, move |req: Request<Msg>| async move {
                    let text = req.into_inner().text;
                    let all = (0..3).map(move |_| Ok(Msg { text: text.clone() }));
                    Ok(Response::new(Box::pin(stream::iter(all))))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

fn crossing<T>(message: T) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut().insert("x-bridge", "1".parse().unwrap());
    req
}

/// A call the router sends across the bridge runs at the far end, whatever
/// its kind; one it doesn't runs where it arrived.
#[test]
fn http3_calls_cross_a_bridge() {
    rt::test(|| async move {
        let pki = certs::Pki::new();
        let tls = pki.server();
        let link = ServerBridge::new().label("h3-test");
        let far_link = link.clone();
        let far = Slot::new("far")
            .add_server(move |_slot| {
                Server::builder()
                    .bridge(&far_link)
                    .add_service(Side { side: "far" })
            })
            .serve();
        let near = Slot::new("near")
            .add_server(move |_slot| {
                Server::builder()
                    .listen("127.0.0.1:0".parse().unwrap())
                    .http3_only(true)
                    .tls_config(tls.clone())
                    .unwrap()
                    .route(|req: &RouteRequest| {
                        let metadata = req.metadata();
                        if metadata.contains_key("x-read") && req.message().is_none() {
                            // Read the message first, then cross.
                            return Route::ReadMessage;
                        }
                        match metadata.get("x-bridge") {
                            Some(_) => Route::Bridge,
                            None => Route::Here,
                        }
                    })
                    .bridge(&link)
                    .add_service(Side { side: "near" })
            })
            .serve();
        far.ready().await.unwrap();
        near.ready().await.unwrap();
        let addr = near.local_addrs()[0];
        let endpoint = Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .http3(true)
            .tls_config(pki.client())
            .unwrap();
        let client = Client::new(endpoint.connect_lazy());
        let at = |req| client.unary(req, "/b.Side/Where", Codec::default());
        let here = at(Request::new(Msg::default())).await.unwrap();
        assert_eq!(here.into_inner().text, "near");
        let there = at(crossing(Msg::default())).await.unwrap();
        assert_eq!(there.into_inner().text, "far");
        // What was read for the router crosses with the call.
        let mut read = crossing(Msg::default());
        read.metadata_mut().insert("x-read", "1".parse().unwrap());
        assert_eq!(at(read).await.unwrap().into_inner().text, "far");

        let messages = stream::iter((0..5).map(|_| Msg::default()));
        let counted = client
            .client_streaming(crossing(messages), "/b.Side/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(counted.into_inner().text, "far 5");

        let hello = Msg {
            text: "hello".into(),
        };
        let mut repeated = client
            .server_streaming(crossing(hello), "/b.Side/Repeat", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let mut n = 0;
        while let Some(msg) = repeated.message().await.unwrap() {
            assert_eq!(msg.text, "hello");
            n += 1;
        }
        assert_eq!(n, 3);

        // A method the far end doesn't serve fails there, not here.
        let status = client
            .unary(crossing(Msg::default()), "/b.Side/Nope", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unimplemented, "{status:?}");

        client.inner().close();
        near.shutdown();
        near.await.unwrap();
        far.shutdown();
        far.await.unwrap();
    });
}

/// Says the server at its target owns every key.
#[derive(Clone)]
struct Elsewhere(RemoteTarget);

impl Placement for Elsewhere {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Remote(self.0.clone())
    }
}

/// An HTTP/3 call whose key another server owns is forwarded there, over
/// HTTP/2, both ways.
#[test]
fn http3_calls_are_forwarded() {
    rt::test(|| async move {
        let pki = certs::Pki::new();
        let tls = pki.server();
        let owner = Slot::new("owner")
            .add_server(|_slot| {
                Server::builder()
                    .listen("127.0.0.1:0".parse().unwrap())
                    .add_service(Side { side: "owner" })
            })
            .serve();
        owner.ready().await.unwrap();
        let to = RemoteTarget::new(owner.local_addrs()[0].to_string().parse().unwrap());
        let front = Slot::new("front")
            .add_server(move |_slot| {
                Server::builder()
                    .listen("127.0.0.1:0".parse().unwrap())
                    .http3_only(true)
                    .tls_config(tls.clone())
                    .unwrap()
                    .route_by(Elsewhere(to.clone()), |_req: &RouteRequest| {
                        Route::Key(RouteKey::from(1u64))
                    })
                    .remote_calls(RemoteCalls::Forward)
                    .add_service(Side { side: "front" })
            })
            .serve();
        front.ready().await.unwrap();
        let addr = front.local_addrs()[0];
        let endpoint = Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .http3(true)
            .tls_config(pki.client())
            .unwrap();
        let client = Client::new(endpoint.connect_lazy());
        let there = client
            .unary(
                Request::new(Msg::default()),
                "/b.Side/Where",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(there.into_inner().text, "owner");
        let messages = stream::iter((0..4).map(|_| Msg::default()));
        let counted = client
            .client_streaming(Request::new(messages), "/b.Side/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(counted.into_inner().text, "owner 4");
        client.inner().close();
        front.shutdown();
        front.await.unwrap();
        owner.shutdown();
        owner.await.unwrap();
    });
}
