//! `Endpoint::local_address` and `TcpConnector::local_address`: the client's
//! connections leave from the chosen source address, for the target's
//! addresses of its family.

use crate::common;

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use grpc_compio::client::{Endpoint, Grpc as Client, TcpConnector};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, Listener, ListenerOptions, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Peer {
    #[prost(string, tag = "1")]
    addr: String,
}

type Codec = ProstCodec<Peer, Peer>;

/// Answers with the address the call came from.
#[derive(Clone)]
struct WhoAsks;

impl NamedService for WhoAsks {
    const NAME: &'static str = "test.WhoAsks";
}

impl Service for WhoAsks {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(call, |request: Request<Peer>| async move {
                let addr = request
                    .remote_addr()
                    .map(|a| a.to_string())
                    .unwrap_or_default();
                Ok(Response::new(Peer { addr }))
            })
            .await
    }
}

/// Serves [`WhoAsks`] on `addr`, or `None` when its family isn't available.
async fn serve(addr: SocketAddr) -> Option<common::Running> {
    let listener = Listener::bind(addr, ListenerOptions::new()).await.ok()?;
    let addr = listener.local_addr().unwrap();
    let stop = common::Trigger::default();
    let mut server = Server::builder();
    let router = server.add_service(WhoAsks);
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Some(common::Running {
        addr,
        stop,
        serving,
    })
}

/// Where the server saw the call on `endpoint` come from.
async fn source(endpoint: Endpoint) -> Result<SocketAddr, Status> {
    let client = Client::new(endpoint.connect_lazy());
    let answer = client
        .unary(
            Request::new(Peer::default()),
            "/test.WhoAsks/Ask",
            Codec::default(),
        )
        .await?;
    Ok(answer.into_inner().addr.parse().unwrap())
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}")).unwrap()
}

/// A source address on this host other than the one the system would
/// choose: another loopback address on compio (Linux routes all of
/// 127/8 to loopback); on compio-sim and on systems that give loopback
/// only 127.0.0.1 (macOS), the host's own address.
async fn other_v4_source(server: SocketAddr) -> IpAddr {
    if cfg!(any(compio_sim, not(target_os = "linux"))) {
        source(endpoint(server)).await.unwrap().ip()
    } else {
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))
    }
}

#[test]
fn the_server_sees_the_chosen_ipv4_source() {
    rt::test(|| async {
        let server = serve("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let chosen = other_v4_source(server.addr).await;
        let seen = source(endpoint(server.addr).local_address(chosen))
            .await
            .unwrap();
        assert_eq!(seen.ip(), chosen);
        // `None` lets the system choose again.
        let seen = source(
            endpoint(server.addr)
                .local_address(chosen)
                .local_address(None),
        )
        .await
        .unwrap();
        assert_eq!(seen.ip(), source(endpoint(server.addr)).await.unwrap().ip());
        server.shutdown().await;
    });
}

#[test]
fn the_server_sees_the_chosen_ipv6_source() {
    rt::test(|| async {
        let Some(server) = serve("[::1]:0".parse().unwrap()).await else {
            return; // No IPv6 here.
        };
        let chosen = IpAddr::V6(Ipv6Addr::LOCALHOST);
        let seen = source(endpoint(server.addr).local_address(chosen))
            .await
            .unwrap();
        assert_eq!(seen.ip(), chosen);
        server.shutdown().await;
    });
}

#[test]
fn a_source_of_the_other_family_is_not_used() {
    rt::test(|| async {
        let server = serve("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let seen = source(endpoint(server.addr).local_address(IpAddr::V6(Ipv6Addr::LOCALHOST)))
            .await
            .unwrap();
        assert!(seen.is_ipv4(), "dialed from {seen}");
        server.shutdown().await;
    });
}

// compio-sim lets a socket bind any address, so only the kernel refuses one.
#[cfg(not(compio_sim))]
#[test]
fn a_source_the_host_does_not_have_fails_the_dial() {
    rt::test(|| async {
        let server = serve("127.0.0.1:0".parse().unwrap()).await.unwrap();
        // TEST-NET-1: never an address of this host.
        let elsewhere = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
        let error = source(
            endpoint(server.addr)
                .local_address(elsewhere)
                .connect_timeout(std::time::Duration::from_secs(1)),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), grpc_compio::Code::Unavailable, "{error:?}");
        server.shutdown().await;
    });
}

#[test]
fn a_tcp_connector_binds_the_chosen_source() {
    rt::test(|| async {
        let server = serve("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let chosen = other_v4_source(server.addr).await;
        let connector = TcpConnector::new().local_address(chosen);
        let channel = endpoint(server.addr).connect_with_connector_lazy(connector);
        let client = Client::new(channel);
        let answer = client
            .unary(
                Request::new(Peer::default()),
                "/test.WhoAsks/Ask",
                Codec::default(),
            )
            .await
            .unwrap();
        let seen: SocketAddr = answer.into_inner().addr.parse().unwrap();
        assert_eq!(seen.ip(), chosen);
        server.shutdown().await;
    });
}
