//! Serving on several cores with real threads (compio only):
//! `serve_per_core`, and `PerCoreServer::start` from async code.
#![cfg(not(grpc_compio_sim))]

use std::collections::HashSet;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Core, CoreId};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{PerCoreServer, Router, Server, serve_per_core};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};
#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

/// Answers with where the handler ran and the core the service was built
/// for.
struct WhoAmI {
    core: CoreId,
}

impl NamedService for WhoAmI {
    const NAME: &'static str = "test.WhoAmI";
}

/// The name of the thread this code runs on.
fn running_on() -> String {
    std::thread::current().name().unwrap_or("?").to_owned()
}

impl Service for WhoAmI {
    async fn call(&self, call: Call) -> Status {
        let core = self.core.get();
        Grpc::new(ProstCodec::<Msg, Msg>::default())
            .unary(call, |_req| async move {
                Ok(Response::new(Msg {
                    text: format!("{}/{core}", running_on()),
                }))
            })
            .await
    }
}

/// Asks `addr` over `connections` connections; returns each answer.
async fn ask(addr: std::net::SocketAddr, connections: usize) -> HashSet<String> {
    let mut seen = HashSet::new();
    // Many connections, so the kernel (or the simulation) spreads them
    // across the cores' sockets.
    for _ in 0..connections {
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        let reply = client
            .unary(
                Request::new(Msg::default()),
                "/test.WhoAmI/Ask",
                ProstCodec::<Msg, Msg>::default(),
            )
            .await
            .unwrap()
            .into_inner()
            .text;
        // The handler runs on the core its service was built for.
        let (thread, core) = reply.split_once('/').unwrap();
        assert_eq!(thread, format!("grpc-compio-core-{core}"));
        seen.insert(reply);
        client.inner().close();
    }
    seen
}

/// Runs `body` where `PerCoreServer::start` can start `cores` cores.
async fn with_cores<T: 'static>(cores: usize, body: impl Future<Output = T> + 'static) -> T {
    let _ = cores;
    body.await
}

fn who_am_i(core: Core) -> Router {
    Server::builder().add_service(WhoAmI { core: core.id() })
}

#[test]
fn started_cores_each_take_connections() {
    rt::test(|| {
        with_cores(4, async {
            let server = PerCoreServer::start(4, "127.0.0.1:0".parse().unwrap(), who_am_i)
                .await
                .unwrap();
            let seen = ask(server.local_addr().expect("a shared address"), 64).await;
            if cfg!(target_os = "linux") {
                assert!(
                    seen.len() > 1,
                    "connections reached several cores: {seen:?}"
                );
            }
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn started_cores_hold_the_port() {
    rt::test(|| {
        with_cores(2, async {
            let server = PerCoreServer::start(2, "127.0.0.1:0".parse().unwrap(), who_am_i)
                .await
                .unwrap();
            // A plain listener (without SO_REUSEPORT) on the same port fails.
            assert!(
                rt::TcpListener::bind(server.local_addr().expect("a shared address"))
                    .await
                    .is_err()
            );
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn start_on_a_port_in_use_fails() {
    rt::test(|| {
        with_cores(2, async {
            let taken = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = taken.local_addr().unwrap();
            let err = PerCoreServer::start(2, addr, who_am_i).await.unwrap_err();
            assert!(matches!(err, Error::Bind { .. }), "{err:?}");
        })
    });
}

#[test]
fn calls_spread_across_cores_and_stay_on_their_core() {
    let server = serve_per_core(4, "127.0.0.1:0".parse().unwrap(), who_am_i).unwrap();
    let seen = rt::block_on(ask(server.local_addr().expect("a shared address"), 64));
    if cfg!(target_os = "linux") {
        assert!(
            seen.len() > 1,
            "connections reached several cores: {seen:?}"
        );
    }
    server.shutdown();
    server.join().unwrap();
}

#[test]
fn port_in_use_fails_at_once() {
    let a = serve_per_core(2, "127.0.0.1:0".parse().unwrap(), who_am_i).unwrap();
    // A plain listener (without SO_REUSEPORT) on the same port fails.
    assert!(std::net::TcpListener::bind(a.local_addr().unwrap()).is_err());
    a.shutdown();
    a.join().unwrap();
}

#[test]
fn wait_sees_threaded_cores_stop() {
    let a = serve_per_core(2, "127.0.0.1:0".parse().unwrap(), who_am_i).unwrap();
    a.shutdown();
    rt::block_on(a.wait()).unwrap();
}
