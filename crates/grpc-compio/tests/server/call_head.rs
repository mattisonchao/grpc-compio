//! What a handler reads from the request head: the authority, from
//! `:authority` or else `host`, the path with its query, the addresses of
//! the connection, and the extensions.

use crate::common;

use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers with the call's authority and path, as `authority path`.
struct Head;

impl NamedService for Head {
    const NAME: &'static str = "test.Head";
}

impl Service for Head {
    async fn call(&self, call: Call) -> Status {
        let text = format!(
            "{} {}",
            call.authority().unwrap_or("-"),
            call.path_and_query()
        );
        assert_eq!(call.uri().path(), call.path());
        Grpc::new(Codec::default())
            .unary(
                call,
                move |_req| async move { Ok(Response::new(Msg { text })) },
            )
            .await
    }
}

async fn answer(req: http::Request<()>) -> String {
    let running = common::start(Head, Server::builder()).await;
    let mut send = common::connect(running.addr).await;
    let answer = common::call(&mut send, req, common::framed_msg(&Msg::default())).await;
    assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
    running.shutdown().await;
    answer.decoded::<Msg>().remove(0).text
}

fn request(uri: &str) -> http::request::Builder {
    http::Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
}

#[test]
fn authority_and_path_with_query() {
    rt::test(|| async {
        let req = request("http://example.com:6648/test.Head/Who?shard=7")
            .body(())
            .unwrap();
        assert_eq!(answer(req).await, "example.com:6648 /test.Head/Who?shard=7");
    });
}

#[test]
fn authority_falls_back_to_host() {
    rt::test(|| async {
        let req = request("/test.Head/Who")
            .header("host", "by-host:1")
            .body(())
            .unwrap();
        assert_eq!(answer(req).await, "by-host:1 /test.Head/Who");
    });
}

#[test]
fn authority_from_our_client() {
    rt::test(|| async {
        use grpc_compio::client::{Endpoint, Grpc as Client};
        let running = common::start(Head, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", running.addr)).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        let reply = client
            .unary(
                grpc_compio::Request::new(Msg::default()),
                "/test.Head/Who",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            reply.into_inner().text,
            format!("{} /test.Head/Who", running.addr)
        );
        client.inner().close();
        running.shutdown().await;
    });
}

/// Put in a call's extensions, for the handler to find.
#[derive(Clone, Debug, PartialEq)]
struct Note(&'static str);

/// Answers with the addresses of the call's connection, as `local remote`:
/// the handler's request says the same as the call, extensions too.
struct Addresses;

impl NamedService for Addresses {
    const NAME: &'static str = "test.Addresses";
}

impl Service for Addresses {
    async fn call(&self, mut call: Call) -> Status {
        assert_eq!(call.extensions().get::<Note>(), None);
        call.extensions_mut().insert(Note("seen"));
        assert_eq!(call.extensions().get(), Some(&Note("seen")));
        let (local, remote) = (call.local_addr(), call.remote_addr());
        Grpc::new(Codec::default())
            .unary(call, move |req| async move {
                assert_eq!((req.local_addr(), req.remote_addr()), (local, remote));
                assert_eq!(req.extensions().get(), Some(&Note("seen")));
                let text = format!("{} {}", local.unwrap(), remote.unwrap());
                Ok(Response::new(Msg { text }))
            })
            .await
    }
}

#[test]
fn addresses_and_extensions() {
    rt::test(|| async {
        let running = common::start(Addresses, Server::builder()).await;
        let stream = rt::TcpStream::connect(running.addr).await.unwrap();
        let client = stream.local_addr();
        let mut send = super::slot_lanes::h2_on(stream).await;
        let req = common::request("/test.Addresses/Who", &[]);
        let answer = common::call(&mut send, req, common::framed_msg(&Msg::default())).await;
        assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
        let text = answer.decoded::<Msg>().remove(0).text;
        assert_eq!(text, format!("{} {client}", running.addr));
        drop(send);
        running.shutdown().await;
    });
}
