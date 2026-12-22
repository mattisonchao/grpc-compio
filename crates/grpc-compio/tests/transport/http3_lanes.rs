//! HTTP/3 on `PerSlot` servers with `Server::http3(true)`: each server
//! serves HTTP/3 on UDP on its own `listen` port, every slot, next to h2 on
//! TCP; two such servers keep their datagrams apart.

use std::net::SocketAddr;

use crate::certs;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, PerSlot, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The reply: the server that answered.
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Names the server it runs in.
struct Named(String);

impl NamedService for Named {
    const NAME: &'static str = "test.Named";
}

impl Service for Named {
    async fn call(&self, call: Call) -> Status {
        let text = self.0.clone();
        Grpc::new(Codec::default())
            .unary(call, move |_req: Request<Msg>| async move {
                Ok(Response::new(Msg { text }))
            })
            .await
    }
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Asks the server at `addr` over HTTP/3 (or h2): its answer, and the
/// response's `alt-svc`.
async fn ask(addr: SocketAddr, pki: &certs::Pki, http3: bool) -> (String, Option<String>) {
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(http3)
        .tls_config(pki.client())
        .unwrap();
    let client = Client::new(endpoint.connect_lazy());
    let reply = client
        .unary(
            Request::new(Msg::default()),
            "/test.Named/Ask",
            Codec::default(),
        )
        .await
        .unwrap();
    let alt_svc = reply
        .metadata()
        .get("alt-svc")
        .map(|v| v.to_str().unwrap().to_owned());
    client.inner().close();
    (reply.into_inner().text, alt_svc)
}

#[test]
fn an_http3_server_serves_h3_on_its_port() {
    let pki = certs::Pki::new();
    let tls = pki.server();
    let server = PerSlot::new(2)
        .serve(move |slot| {
            [Server::builder()
                .listen(any())
                .http3(true)
                .tls_config(tls.clone())
                .unwrap()
                .add_service(Named(format!("{}", slot.id())))]
        })
        .unwrap();
    let addr = server.local_addr().unwrap();
    rt::block_on(async {
        let (text, _) = ask(addr, &pki, true).await;
        assert!(text == "0" || text == "1", "{text}");
        // h2 on the same port points at HTTP/3 there.
        let (_, alt_svc) = ask(addr, &pki, false).await;
        let alt_svc = alt_svc.expect("an alt-svc header");
        assert!(alt_svc.contains(&format!(":{}", addr.port())), "{alt_svc}");
    });
    server.shutdown();
    server.join().unwrap();
}

#[test]
fn http3_without_tls_is_config_error() {
    let started = PerSlot::new(2).serve(|_slot| {
        [Server::builder()
            .listen(any())
            .http3(true)
            .add_service(Named(String::new()))]
    });
    match started {
        Err(Error::Config(message)) => assert!(message.contains("tls_config"), "{message}"),
        Err(other) => panic!("expected Error::Config, got {other:?}"),
        Ok(server) => {
            server.shutdown();
            let _ = server.join();
            panic!("expected Error::Config, but it started");
        }
    }
}

/// Two HTTP/3 servers on a slot, each on its own port with steering on:
/// every HTTP/3 call reaches the service of the port it was sent to.
#[test]
fn two_http3_servers_keep_datagrams_apart() {
    let pki = certs::Pki::new();
    let tls = pki.server();
    let server = PerSlot::new(2)
        .serve(move |slot| {
            let named = |name: &str| {
                Server::builder()
                    .listen(any())
                    .http3(true)
                    .tls_config(tls.clone())
                    .unwrap()
                    .add_service(Named(format!("{name}/{}", slot.id())))
            };
            [named("A"), named("B")]
        })
        .unwrap();
    let addrs = server.local_addrs().to_vec();
    rt::block_on(async {
        for _ in 0..8 {
            for (addr, name) in [(addrs[0], "A"), (addrs[1], "B")] {
                let (text, _) = ask(addr, &pki, true).await;
                assert!(
                    text.starts_with(&format!("{name}/")),
                    "{text} on {name}'s port"
                );
            }
        }
    });
    server.shutdown();
    server.join().unwrap();
}
