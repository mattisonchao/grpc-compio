//! Serving on several cores: on compio each core is a thread, and on
//! compio-sim a core of one simulated process. The tests of threads
//! themselves run on compio only.

#[cfg(compio_sim)]
use crate::common;

use std::collections::HashSet;
use std::future::Future;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Core, CoreId};
use grpc_compio::rt;
#[cfg(not(compio_sim))]
use grpc_compio::server::serve_per_core;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{PerCoreServer, Router, Server};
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

/// Where this code runs: its thread's name on compio, and its simulated
/// core on compio-sim, named as `PerCoreServer` names its threads.
fn running_on() -> String {
    #[cfg(not(compio_sim))]
    return std::thread::current().name().unwrap_or("?").to_owned();
    #[cfg(compio_sim)]
    return match compio_sim::process::core_index() {
        Some(index) => format!("grpc-compio-core-{index}"),
        None => "?".to_owned(),
    };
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

/// Runs `body` where `PerCoreServer::start` can start `cores` cores: on the
/// test's thread on compio, and in a process with that many cores on
/// compio-sim.
async fn with_cores<T: 'static>(cores: usize, body: impl Future<Output = T> + 'static) -> T {
    #[cfg(not(compio_sim))]
    {
        let _ = cores;
        body.await
    }
    #[cfg(compio_sim)]
    {
        let process = compio_sim::process::Builder::new("server").cores(cores);
        common::on_process(process, body).join().await
    }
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
            if cfg!(any(target_os = "linux", compio_sim)) {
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

// serve_per_core starts threads, which compio-sim does not simulate; on
// compio-sim the tests above start the cores with PerCoreServer::start.
#[cfg(not(compio_sim))]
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

#[cfg(not(compio_sim))]
#[test]
fn port_in_use_fails_at_once() {
    let a = serve_per_core(2, "127.0.0.1:0".parse().unwrap(), who_am_i).unwrap();
    // A plain listener (without SO_REUSEPORT) on the same port fails.
    assert!(std::net::TcpListener::bind(a.local_addr().unwrap()).is_err());
    a.shutdown();
    a.join().unwrap();
}

#[cfg(not(compio_sim))]
#[test]
fn wait_sees_threaded_cores_stop() {
    let a = serve_per_core(2, "127.0.0.1:0".parse().unwrap(), who_am_i).unwrap();
    a.shutdown();
    rt::block_on(a.wait()).unwrap();
}

/// Under compio-sim the cores are the calling process's: asking for more
/// than it has, or calling from no process, is a configuration error, before
/// anything binds.
#[cfg(compio_sim)]
#[test]
fn more_cores_than_the_simulated_process_has_is_a_config_error() {
    use grpc_compio::server::{serve_per_core, serve_per_core_with};

    fn assert_config(result: Result<(), Error>, says: &str) {
        match result {
            Err(Error::Config(message)) => {
                assert!(message.contains(says), "{message}");
                assert!(message.contains("Builder::cores"), "{message}");
            }
            other => panic!("expected Error::Config, got {other:?}"),
        }
    }

    rt::test(|| async {
        let addr = "127.0.0.1:0".parse().unwrap();
        assert_config(
            serve_per_core(1, addr, who_am_i).map(drop),
            "in no simulated process",
        );
        common::on_process(
            compio_sim::process::Builder::new("server").cores(2),
            async move {
                assert_config(
                    serve_per_core(3, addr, who_am_i).map(drop),
                    "its process has 2",
                );
                assert_config(
                    serve_per_core_with(3, |_core| async {
                        Err::<(Router, grpc_compio::server::Listener), _>(std::io::Error::other(
                            "no core starts",
                        ))
                    })
                    .map(drop),
                    "its process has 2",
                );
                assert_config(
                    PerCoreServer::start(3, addr, who_am_i).await.map(drop),
                    "its process has 2",
                );
                #[cfg(feature = "http3")]
                assert_config(
                    grpc_compio::server::serve_per_core_http3(3, addr, who_am_i).map(drop),
                    "its process has 2",
                );
            },
        )
        .join()
        .await;
    });
}
