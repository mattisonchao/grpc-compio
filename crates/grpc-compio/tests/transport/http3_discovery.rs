//! HTTP/3 discovery on the client: a server advertises HTTP/3 with
//! `alt-svc` on its h2 responses, and new connections to it go over
//! HTTP/3; when QUIC fails (UDP blocked), calls stay on h2, and HTTP/3 is
//! tried again only after a backoff.
//!
//! The h2 server here answers "h2" and advertises an HTTP/3 port where
//! either an HTTP/3 server answering "h3" listens, or nothing answers.

use crate::certs;
use crate::common;

use std::net::SocketAddr;
use std::time::Duration;

use compio::net::UdpSocket;

use common::Trigger;
#[cfg(not(compio_sim))]
use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
#[cfg(not(compio_sim))]
use grpc_compio::client::lb::Policy;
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

/// The client's connect timeout: room for an h2 TLS handshake on a loaded
/// machine, where 300 ms, and then 2 s, ran out (#167).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long an HTTP/3 attempt may take before the dial falls back to h2:
/// half the connect timeout, at most 3 s (`HTTP3_ATTEMPT` in dial.rs).
const HTTP3_ATTEMPT: Duration = Duration::from_secs(3);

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
            .connect_timeout(CONNECT_TIMEOUT)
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

/// An h2 server advertising `h3_port`, and, given `h3` (bound to that
/// port), an HTTP/3 server on it.
async fn start(h3_port: u16, h3: Option<std::net::UdpSocket>) -> Servers {
    let pki = certs::Pki::new();
    let stops = vec![Trigger::default(), Trigger::default()];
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
            .listener(listener)
            .serve_with_shutdown(stops[0].clone().wait()),
    )];
    if let Some(h3) = h3 {
        let mut server = Server::builder()
            .http3_socket(h3)
            .tls_config(pki.server())
            .unwrap();
        serving.push(rt::spawn(
            server
                .add_service(Named {
                    name: "h3",
                    h3_port: None,
                })
                .serve_with_shutdown(stops[1].clone().wait()),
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
    rt::test(|| async {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        let servers = start(port, Some(socket)).await;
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
    rt::test(|| async {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        let servers = start(port, Some(socket)).await;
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

/// The advertised HTTP/3 port, where nothing answers. Each HTTP/3 attempt
/// dials from a QUIC endpoint of its own, so it shows as datagrams from a
/// source address not seen before; an abandoned attempt may go on
/// retransmitting for a while from its old one, which is no new attempt
/// (counting datagrams took those for one under load, #167).
struct Hole {
    socket: UdpSocket,
    seen: std::collections::HashSet<SocketAddr>,
}

impl Hole {
    async fn bind() -> Self {
        Hole {
            socket: UdpSocket::bind("127.0.0.1:0").await.unwrap(),
            seen: Default::default(),
        }
    }

    fn port(&self) -> u16 {
        self.socket.local_addr().unwrap().port()
    }

    /// The new attempts among the datagrams that came, waiting up to
    /// `first` for the first of them, then while more keep coming.
    async fn new_attempts(&mut self, first: Duration) -> usize {
        let mut new = 0;
        let mut wait = first;
        while let Ok(received) = rt::timeout(wait, self.socket.recv_from(vec![0u8; 2048])).await {
            let Ok((_, from)) = received.0 else {
                break;
            };
            if self.seen.insert(from) {
                new += 1;
            }
            wait = Duration::from_millis(10);
        }
        new
    }
}

// Calls run on the wall clock on compio, where a loaded machine stretches
// any step: bounds that only hold on time are checked on compio-sim's
// virtual clock, and a check that needs a step to finish inside the
// backoff runs only when it did (#167).
#[test]
fn udp_blocked_falls_back_to_h2_and_backs_off() {
    rt::test(|| async {
        // Nothing answers on the advertised HTTP/3 port.
        let mut hole = Hole::bind().await;
        let servers = start(hole.port(), None).await;
        let c = servers.client();
        assert_eq!(who(&c).await, "h2");
        // The next call tries HTTP/3, which gets no answer, and goes on h2
        // within the connect timeout.
        let start = rt::now();
        assert_eq!(who(&c).await, "h2");
        let fell_back = rt::now();
        if cfg!(compio_sim) {
            let took = fell_back - start;
            assert!(took < HTTP3_ATTEMPT + Duration::from_secs(1), "{took:?}");
        }
        assert!(
            hole.new_attempts(Duration::from_secs(5)).await > 0,
            "HTTP/3 was tried"
        );
        // During the backoff, calls stay on h2 without trying again. The
        // backoff (1 s) starts when the attempt times out, `HTTP3_ATTEMPT`
        // after `start` at the earliest, as nothing answers.
        for _ in 0..5 {
            assert_eq!(who(&c).await, "h2");
        }
        let tried = hole.new_attempts(Duration::from_millis(10)).await;
        let backoff_ends = start + HTTP3_ATTEMPT + Duration::from_secs(1);
        if rt::now() < backoff_ends {
            assert_eq!(tried, 0, "no HTTP/3 attempt during the backoff");
        }
        // After it, a later advertisement tries HTTP/3 again; calls still
        // succeed on h2. Calls go on until that attempt shows: when the
        // backoff ends, and when the attempt starts, is up to a loaded
        // machine (#167).
        rt::sleep(Duration::from_millis(1100)).await;
        let mut tried = 0;
        for _ in 0..60 {
            assert_eq!(who(&c).await, "h2");
            tried = hole.new_attempts(Duration::from_millis(10)).await;
            if tried > 0 {
                break;
            }
            rt::sleep(Duration::from_millis(500)).await;
        }
        assert!(tried > 0, "HTTP/3 tried again after the backoff");
        c.inner().close();
        servers.stop().await;
    });
}

/// A resolver that gives one update, then nothing.
#[cfg(not(compio_sim))]
struct OneUpdate(Option<ResolverUpdate>);

#[cfg(not(compio_sim))]
impl NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

/// A server whose name resolves to a silent address first (`::1` for a
/// server on `127.0.0.1`; here 127.0.0.2, which refuses TCP but never
/// answers UDP): the move to HTTP/3 races the addresses as h2 does, so it
/// doesn't spend its attempt on the silent one and fall back to h2
/// (#154).
#[cfg(not(compio_sim))]
#[test]
fn the_move_to_http3_tries_every_address() {
    rt::test(|| async {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        let servers = start(port, Some(socket)).await;
        let silent = SocketAddr::new([127, 0, 0, 2].into(), servers.h2.port());
        let endpoint = Endpoint::from_shared(format!("https://{}", servers.h2))
            .unwrap()
            .connect_timeout(Duration::from_secs(2))
            .tls_config(servers.client_tls.clone())
            .unwrap();
        let update = ResolverUpdate::new(vec![ResolvedEndpoint::new([silent, servers.h2])]);
        let channel = Channel::balance_with(endpoint, OneUpdate(Some(update)), Policy::default());
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await, "h2", "learns of HTTP/3 over h2");
        assert_eq!(who(&c).await, "h3", "then moves to it");
        channel.close();
        servers.stop().await;
    });
}

/// The advertised HTTP/3 port answers with a certificate the client doesn't
/// trust: the HTTP/3 attempt fails at once (not by its time limit), and the
/// call goes on h2.
#[test]
fn an_http3_handshake_failure_falls_back_to_h2() {
    rt::test(|| async {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        let servers = start(port, None).await;
        // An HTTP/3 server under a certificate of another authority.
        let stranger = certs::Pki::new();
        let stop = Trigger::default();
        let mut h3 = Server::builder()
            .http3_socket(socket)
            .tls_config(stranger.server())
            .unwrap();
        let h3 = rt::spawn(
            h3.add_service(Named {
                name: "h3",
                h3_port: None,
            })
            .serve_with_shutdown(stop.clone().wait()),
        );
        let endpoint = Endpoint::from_shared(format!("https://{}", servers.h2))
            .unwrap()
            // Long enough that the HTTP/3 attempt fails before its limit.
            .connect_timeout(Duration::from_secs(8))
            .tls_config(servers.client_tls.clone())
            .unwrap();
        let c = Client::new(endpoint.connect_lazy());
        assert_eq!(who(&c).await, "h2", "learns of HTTP/3 over h2");
        let start = rt::now();
        assert_eq!(who(&c).await, "h2", "stays on h2");
        assert!(
            rt::now() - start < Duration::from_secs(4),
            "{:?}",
            rt::now() - start
        );
        c.inner().close();
        stop.fire();
        h3.await.unwrap().unwrap();
        servers.stop().await;
    });
}
