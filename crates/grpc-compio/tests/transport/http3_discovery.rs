//! HTTP/3 discovery on the client: a server advertises HTTP/3 with
//! `alt-svc` on its h2 responses, and new connections to it go over
//! HTTP/3; when QUIC fails (UDP blocked), calls stay on h2, and HTTP/3 is
//! tried again only after a backoff. On compio only: the deterministic
//! runtime has no UDP.
//!
//! The h2 server here answers "h2" and advertises an HTTP/3 port where
//! either an HTTP/3 server answering "h3" listens, or nothing answers.

#![cfg(not(grpc_compio_sim))]

use crate::certs;
use crate::common;

use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use common::Trigger;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers `name`, and advertises HTTP/3 on `h3_port` if set.
#[derive(Clone)]
struct Named {
    name: &'static str,
    h3_port: Option<u16>,
}

impl NamedService for Named {
    const NAME: &'static str = "test.Named";
}

impl Service for Named {
    async fn call(&self, call: Call) -> Status {
        let this = self.clone();
        Grpc::new(Codec::default())
            .unary(call, move |_req| async move {
                let mut response = Response::new(Msg {
                    text: this.name.to_owned(),
                });
                if let Some(port) = this.h3_port {
                    let value = format!("h3=\":{port}\"; ma=3600").parse().unwrap();
                    response.metadata_mut().insert("alt-svc", value);
                }
                Ok(response)
            })
            .await
    }
}

struct Servers {
    h2: SocketAddr,
    client_tls: grpc_compio::transport::ClientTlsConfig,
    /// One trigger per server: a trigger wakes one waiter.
    stops: Vec<Trigger>,
    serving: Vec<rt::JoinHandle<Result<(), Error>>>,
}

impl Servers {
    fn client(&self) -> Client<Channel> {
        let endpoint = Endpoint::from_shared(format!("https://{}", self.h2))
            .unwrap()
            .connect_timeout(Duration::from_millis(300))
            .tls_config(self.client_tls.clone())
            .unwrap();
        Client::new(endpoint.connect_lazy())
    }

    async fn stop(self) {
        self.stops.iter().for_each(Trigger::fire);
        for serving in self.serving {
            serving.await.unwrap().unwrap();
        }
    }
}

/// An h2 server advertising `h3_port`, and, with `serve_h3`, an HTTP/3
/// server on it.
async fn start(h3: &UdpSocket, serve_h3: bool) -> Servers {
    let pki = certs::Pki::new();
    let stops = vec![Trigger::default(), Trigger::default()];
    let h3_port = h3.local_addr().unwrap().port();
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let h2 = listener.local_addr().unwrap();
    let mut server = Server::builder().tls_config(pki.server()).unwrap();
    let mut serving = vec![rt::spawn(
        server
            .add_service(Named {
                name: "h2",
                h3_port: Some(h3_port),
            })
            .serve_with_listener(listener, stops[0].clone().wait()),
    )];
    if serve_h3 {
        let mut server = Server::builder().tls_config(pki.server()).unwrap();
        serving.push(rt::spawn(
            server
                .add_service(Named {
                    name: "h3",
                    h3_port: None,
                })
                .serve_http3_with_socket(h3.try_clone().unwrap(), stops[1].clone().wait()),
        ));
    }
    Servers {
        h2,
        client_tls: pki.client(),
        stops,
        serving,
    }
}

async fn who(c: &Client<Channel>) -> String {
    c.unary(
        Request::new(Msg::default()),
        "/test.Named/Who",
        Codec::default(),
    )
    .await
    .unwrap()
    .into_inner()
    .text
}

#[test]
fn new_calls_move_to_advertised_http3() {
    rt::block_on(async {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let servers = start(&socket, true).await;
        let c = servers.client();
        // The first call learns of HTTP/3 over h2.
        assert_eq!(who(&c).await, "h2");
        // The next ones go over HTTP/3, on a new connection.
        for _ in 0..3 {
            assert_eq!(who(&c).await, "h3");
        }
        c.inner().close();
        servers.stop().await;
    });
}

#[test]
fn http3_false_stays_on_h2() {
    rt::block_on(async {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let servers = start(&socket, true).await;
        let endpoint = Endpoint::from_shared(format!("https://{}", servers.h2))
            .unwrap()
            .http3(false)
            .tls_config(servers.client_tls.clone())
            .unwrap();
        let c = Client::new(endpoint.connect_lazy());
        for _ in 0..3 {
            assert_eq!(who(&c).await, "h2");
        }
        c.inner().close();
        servers.stop().await;
    });
}

/// Datagrams that reached the black hole so far: each QUIC attempt sends
/// some.
fn datagrams(hole: &UdpSocket) -> usize {
    let mut buf = [0u8; 2048];
    let mut n = 0;
    while hole.recv_from(&mut buf).is_ok() {
        n += 1;
    }
    n
}

#[test]
fn udp_blocked_falls_back_to_h2_and_backs_off() {
    rt::block_on(async {
        // Nothing answers on the advertised HTTP/3 port.
        let hole = UdpSocket::bind("127.0.0.1:0").unwrap();
        hole.set_nonblocking(true).unwrap();
        let servers = start(&hole, false).await;
        let c = servers.client();
        assert_eq!(who(&c).await, "h2");
        // The next call tries HTTP/3, which gets no answer, and goes on h2
        // within the connect timeout.
        let start = Instant::now();
        assert_eq!(who(&c).await, "h2");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "{:?}",
            start.elapsed()
        );
        assert!(datagrams(&hole) > 0, "HTTP/3 was tried");
        // During the backoff, calls stay on h2 without trying again.
        let start = Instant::now();
        for _ in 0..5 {
            assert_eq!(who(&c).await, "h2");
        }
        assert!(
            start.elapsed() < Duration::from_millis(250),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(datagrams(&hole), 0, "no HTTP/3 attempt during the backoff");
        // After it (1 s), the next advertisement tries HTTP/3 again; calls
        // still succeed on h2.
        rt::sleep(Duration::from_millis(1100)).await;
        assert_eq!(who(&c).await, "h2");
        assert_eq!(who(&c).await, "h2");
        assert!(datagrams(&hole) > 0, "HTTP/3 tried again after the backoff");
        c.inner().close();
        servers.stop().await;
    });
}
