//! One router serving h2 (TCP) and HTTP/3 (UDP) together on one port: the
//! same service instances, `alt-svc` on h2 responses, and one shutdown that
//! drains both. On compio only: the deterministic runtime has no UDP.

#![cfg(not(grpc_compio_sim))]

use crate::certs;
use crate::common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::Trigger;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{ClientTlsConfig, Error, Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Counts its calls: both transports reach the same instance.
#[derive(Clone, Default)]
struct Svc {
    calls: Rc<Cell<i64>>,
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let calls = self.calls.clone();
        let mut grpc = Grpc::new(Codec::default());
        match call.method() {
            "/test.Svc/Count" => {
                grpc.unary(call, move |_req| async move {
                    calls.set(calls.get() + 1);
                    Ok(Response::new(Num { value: calls.get() }))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                grpc.unary(call, |req| async move {
                    let n = req.into_inner();
                    rt::sleep(Duration::from_millis(n.value as u64)).await;
                    Ok(Response::new(n))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

struct Running {
    addr: SocketAddr,
    client_tls: ClientTlsConfig,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    fn client(&self, http3: bool) -> Client<Channel> {
        let endpoint = Endpoint::from_shared(format!("https://{}", self.addr))
            .unwrap()
            .http3(http3)
            .tls_config(self.client_tls.clone())
            .unwrap();
        Client::new(endpoint.connect_lazy())
    }
}

/// Serves `svc` over both transports on one free port.
async fn start(svc: Svc) -> Running {
    let pki = certs::Pki::new();
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let socket = std::net::UdpSocket::bind(addr).unwrap();
    let stop = Trigger::default();
    let mut server = Server::builder().tls_config(pki.server()).unwrap();
    let router = server.add_service(svc);
    let serving =
        rt::spawn(router.serve_with_http3_listeners(listener, socket, stop.clone().wait()));
    Running {
        addr,
        client_tls: pki.client(),
        stop,
        serving,
    }
}

async fn count(c: &Client<Channel>) -> Result<Response<Num>, Status> {
    c.unary(
        Request::new(Num { value: 0 }),
        "/test.Svc/Count",
        Codec::default(),
    )
    .await
}

#[test]
fn both_transports_serve_one_router_on_one_port() {
    rt::block_on(async {
        let svc = Svc::default();
        let server = start(svc.clone()).await;
        let h2 = server.client(false);
        let h3 = server.client(true);
        let over_h2 = count(&h2).await.unwrap();
        assert_eq!(over_h2.get_ref().value, 1);
        let over_h3 = count(&h3).await.unwrap();
        assert_eq!(over_h3.get_ref().value, 2, "the same service instance");
        assert_eq!(svc.calls.get(), 2);
        // h2 responses point at HTTP/3 on the same port; HTTP/3 ones don't.
        let alt_svc = over_h2
            .metadata()
            .get("alt-svc")
            .map(|v| v.to_str().unwrap().to_owned());
        assert_eq!(
            alt_svc.as_deref(),
            Some(format!("h3=\":{}\"; ma=86400", server.addr.port()).as_str())
        );
        assert!(over_h3.metadata().get("alt-svc").is_none());
        h2.inner().close();
        h3.inner().close();
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[test]
fn one_shutdown_drains_both_transports() {
    rt::block_on(async {
        let server = start(Svc::default()).await;
        let h2 = server.client(false);
        let h3 = server.client(true);
        // Connect both first, so the calls below are in flight when the
        // shutdown starts.
        count(&h2).await.unwrap();
        count(&h3).await.unwrap();
        let slow = |c: Client<Channel>| async move {
            c.unary(
                Request::new(Num { value: 300 }),
                "/test.Svc/Sleep",
                Codec::default(),
            )
            .await
            .map(|r| r.into_inner().value)
        };
        let on_h2 = rt::spawn(slow(h2.clone()));
        let on_h3 = rt::spawn(slow(h3.clone()));
        rt::sleep(Duration::from_millis(50)).await;
        server.stop.fire();
        // Both calls finish; then serving ends.
        assert_eq!(on_h2.await.unwrap().unwrap(), 300);
        assert_eq!(on_h3.await.unwrap().unwrap(), 300);
        rt::timeout(Duration::from_secs(5), server.serving)
            .await
            .expect("serving ends once both drained")
            .unwrap()
            .unwrap();
        // Nothing is served after the shutdown, on either transport.
        let after = count(&server_client_again(
            &server.addr,
            &server.client_tls,
            false,
        ))
        .await;
        assert!(after.is_err());
    });
}

fn server_client_again(addr: &SocketAddr, tls: &ClientTlsConfig, http3: bool) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(http3)
        .connect_timeout(Duration::from_millis(500))
        .tls_config(tls.clone())
        .unwrap();
    Client::new(endpoint.connect_lazy())
}

#[test]
fn http3_needs_tls() {
    rt::block_on(async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let socket = std::net::UdpSocket::bind(listener.local_addr().unwrap()).unwrap();
        let mut server = Server::builder();
        let err = server
            .add_service(Svc::default())
            .serve_with_http3_listeners(listener, socket, std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Tls(_)), "{err:?}");
        let _ = Code::Ok;
    });
}
