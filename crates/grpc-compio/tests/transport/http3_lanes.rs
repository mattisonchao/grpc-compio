//! HTTP/3 on the servers of `Slots` with `Server::http3(true)`: each server
//! serves HTTP/3 on UDP on its own `listen` port, every slot, next to h2 on
//! TCP; two such servers keep their datagrams apart.

use std::net::SocketAddr;
use std::sync::Arc;

use crate::certs;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{
    Call, Grpc, Listener, ListenerOptions, NamedService, Router, Server, Service, Slot,
    SlotContext, Slots,
};
use grpc_compio::transport::{Error, ServerTlsConfig};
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

/// Serves HTTP/3 and h2 on a port of the system's choice as `name/slot`.
fn named(slot: &SlotContext, name: &str, tls: &ServerTlsConfig) -> Router {
    Server::builder()
        .listen(any())
        .http3(true)
        .tls_config(tls.clone())
        .unwrap()
        .add_service(Named(format!("{name}/{}", slot.id())))
}

/// Two HTTP/3 servers on a slot, each on its own port with steering on:
/// every HTTP/3 call reaches the service of the port it was sent to, and h2
/// there points at it.
#[test]
fn two_http3_servers_keep_datagrams_apart() {
    let pki = certs::Pki::new();
    let (tls_a, tls_b) = (pki.server(), pki.server());
    rt::block_on(async {
        let handle = Slots::new("h3", 2)
            .add_server(move |slot| named(&slot, "A", &tls_a))
            .add_server(move |slot| named(&slot, "B", &tls_b))
            .serve();
        handle.ready().await.unwrap();
        let addrs = handle.local_addrs();
        for _ in 0..8 {
            for (addr, name) in [(addrs[0], "A"), (addrs[1], "B")] {
                let (text, _) = ask(addr, &pki, true).await;
                assert!(
                    text.starts_with(&format!("{name}/")),
                    "{text} on {name}'s port"
                );
            }
        }
        for addr in addrs {
            let (_, alt_svc) = ask(addr, &pki, false).await;
            let alt_svc = alt_svc.expect("an alt-svc header");
            assert!(alt_svc.contains(&format!(":{}", addr.port())), "{alt_svc}");
        }
        handle.shutdown();
        handle.await.unwrap();
    });
}

/// HTTP/3 beside a listener of the application's own is on its port, on a
/// slot and without slots.
#[test]
fn http3_serves_on_the_port_of_an_own_listener() {
    let pki = certs::Pki::new();
    rt::block_on(async {
        // The listener's port is the system's choice for TCP only: its UDP
        // twin, which HTTP/3 then binds, may be another socket's (a QUIC
        // client's, say), and with a listener of its own the server can't
        // move to another port. Then it fails to start, and the test picks
        // again.
        let mut clashes = 0;
        let (slot, addr) = loop {
            let (sender, bound) = std::sync::mpsc::channel();
            let tls = pki.server();
            let slot = Slot::new("h3")
                .add_server(move |_slot| async move {
                    let listener = Listener::bind(any(), ListenerOptions::new()).await?;
                    sender.send(listener.local_addr()?)?;
                    let server = Server::builder().listener(listener).http3(true);
                    Ok(server.tls_config(tls)?.add_service(Named("own".to_owned())))
                })
                .serve();
            match slot.ready().await {
                Ok(()) => break (slot, bound.recv().unwrap()),
                Err(Error::Bind { source, .. })
                    if source.kind() == std::io::ErrorKind::AddrInUse && clashes < 100 =>
                {
                    clashes += 1;
                    assert!(slot.await.is_err(), "it failed to start");
                }
                Err(e) => panic!("the slot didn't start: {e}"),
            }
        };
        for http3 in [true, false] {
            assert_eq!(ask(addr, &pki, http3).await.0, "own");
        }
        slot.shutdown();
        slot.await.unwrap();
    });
}

/// HTTP/3 needs a port, the same on every slot, and `http3_only` no TCP.
#[test]
fn http3_ports_that_cannot_work_are_config_errors() {
    let pki = certs::Pki::new();
    let server = || Server::builder().tls_config(pki.server()).unwrap();
    let expect = |ended: Result<(), Error>, says: &str| match ended {
        Err(Error::Config(message)) => assert!(message.contains(says), "{message}"),
        other => panic!("expected Error::Config ({says}), got {other:?}"),
    };
    rt::block_on(async {
        let mut nowhere = server().http3(true);
        let nowhere = nowhere.add_service(Named(String::new()));
        expect(nowhere.serve().await, "nothing to serve on");

        let listener = Listener::bind(any(), ListenerOptions::new()).await.unwrap();
        let mut no_tcp = server().http3_only(true).listener(listener);
        let no_tcp = no_tcp.add_service(Named(String::new()));
        expect(no_tcp.serve().await, "serves no TCP");

        for (only, says) in [(false, "with HTTP/3"), (true, "with HTTP/3 only")] {
            let tls = pki.server();
            let slots = Slots::new("h3", 2)
                .add_server(move |slot| {
                    let server = Server::builder().listen(any());
                    let server = server.tls_config(tls.clone())?;
                    let mut server = match slot.id().get() {
                        0 => server,
                        _ if only => server.http3_only(true),
                        _ => server.http3(true),
                    };
                    Ok::<_, Error>(server.add_service(Named(String::new())))
                })
                .serve();
            expect(slots.await, says);
        }
    });
}

/// A TLS config whose provider has no TLS 1.3 cipher suite: fine for h2,
/// refused by QUIC.
fn tls12_only(pki: &certs::Pki) -> ServerTlsConfig {
    use rustls::pki_types::pem::PemObject;
    let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(pki.key.as_bytes()).unwrap();
    let cert = rustls::pki_types::CertificateDer::from_pem_slice(pki.cert.as_bytes()).unwrap();
    #[allow(deprecated)]
    let mut provider = rustls::crypto::ring::default_provider();
    provider
        .cipher_suites
        .retain(|suite| suite.version() == &rustls::version::TLS12);
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS12])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    ServerTlsConfig::from_rustls(Arc::new(config))
}

/// HTTP/3 without TLS, or with a config QUIC can't use, fails the slots
/// before any server accepts.
#[test]
fn http3_with_no_tls_it_can_use_fails_the_slots() {
    let pki = certs::Pki::new();
    for (tls, says) in [(None, "tls_config"), (Some(tls12_only(&pki)), "TLS 1.3")] {
        rt::block_on(async {
            let handle = Slots::new("h3", 2)
                .add_server(|_slot| {
                    Server::builder()
                        .listen(any())
                        .add_service(Named(String::new()))
                })
                .add_server(move |_slot| {
                    let mut server = Server::builder().listen(any()).http3(true);
                    if let Some(tls) = &tls {
                        server = server.tls_config(tls.clone())?;
                    }
                    Ok::<_, Error>(server.add_service(Named(String::new())))
                })
                .serve();
            match handle.await {
                Err(Error::Tls(message)) => assert!(message.contains(says), "{message}"),
                other => panic!("expected Error::Tls ({says}), got {other:?}"),
            }
        });
    }
}
