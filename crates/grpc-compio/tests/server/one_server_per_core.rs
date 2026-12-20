//! A core has one server at a time: it takes the core's hand-offs and
//! steered connections. A second server given a core that is served now
//! fails with `Error::Config` before it binds or accepts anything, and the
//! first keeps serving. Once a server stops, a new one can serve as its core.

use bytes::Bytes;
use grpc_compio::routing::Core;
use grpc_compio::server::{Call, Listener, ListenerOptions, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};

use crate::common::placements::{HashPlacement, shard_router};
use crate::common::{Trigger, call, connect, request};

/// Answers every call with OK.
struct Okay;

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

/// A server serving as `core`, routing by hash or not.
fn on_core(core: &Core, routed: bool) -> Router {
    let server = Server::builder().core(core);
    let mut server = if routed {
        server.route_by(HashPlacement::new(core.count()), shard_router)
    } else {
        server
    };
    server.fallback(Okay)
}

async fn bind() -> Listener {
    Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap()
}

fn assert_core_taken(result: Result<(), Error>, core: u32) {
    match result {
        Err(Error::Config(message)) => assert!(
            message.contains(&format!("core {core} of this group already has a server")),
            "the message names the core: {message}"
        ),
        other => panic!("expected Error::Config, got {other:?}"),
    }
}

/// Serves `router` on a new listener until the returned trigger fires.
async fn serving(
    router: Router,
) -> (
    std::net::SocketAddr,
    Trigger,
    rt::JoinHandle<Result<(), Error>>,
) {
    let listener = bind().await;
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let task = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    // Let it start serving, and so claim its core.
    rt::sleep(std::time::Duration::from_millis(10)).await;
    (addr, stop, task)
}

async fn answers(addr: std::net::SocketAddr) {
    let mut h2 = connect(addr).await;
    let answer = call(&mut h2, request("/test.Any/Call", &[]), Bytes::new()).await;
    assert_eq!(answer.code(), Code::Ok);
}

#[test]
fn a_second_server_on_a_served_core_fails_with_config_error() {
    rt::test(|| async {
        for routed in [false, true] {
            let cores: Vec<Core> = Core::group(2).collect();
            let (addr, stop, first) = serving(on_core(&cores[1], routed)).await;
            // Before binding: an address in use still gives the
            // configuration error, not a bind error.
            assert_core_taken(on_core(&cores[1], routed).serve(addr).await, 1);
            assert_core_taken(
                on_core(&cores[1].clone(), routed)
                    .serve_with_shutdown(addr, std::future::ready(()))
                    .await,
                1,
            );
            assert_core_taken(
                on_core(&cores[1], routed)
                    .serve_with_listener(bind().await, std::future::ready(()))
                    .await,
                1,
            );
            // Another core of the group is free.
            on_core(&cores[0], routed)
                .serve_with_listener(bind().await, std::future::ready(()))
                .await
                .unwrap();
            // The first server keeps serving.
            answers(addr).await;
            stop.fire();
            first.await.unwrap().unwrap();
        }
    });
}

#[test]
fn a_core_is_free_again_once_its_server_stops() {
    rt::test(|| async {
        let core = Core::group(1).next().unwrap();
        for _ in 0..3 {
            let (addr, stop, server) = serving(on_core(&core, true)).await;
            answers(addr).await;
            stop.fire();
            server.await.unwrap().unwrap();
        }
        // So is a core whose second server was refused.
        let (_, stop, first) = serving(on_core(&core, true)).await;
        assert_core_taken(
            on_core(&core, true)
                .serve_with_listener(bind().await, std::future::ready(()))
                .await,
            0,
        );
        stop.fire();
        first.await.unwrap().unwrap();
        let (addr, stop, again) = serving(on_core(&core, true)).await;
        answers(addr).await;
        stop.fire();
        again.await.unwrap().unwrap();
    });
}

/// The routers of `serve_per_core` serve through the same check: cores whose
/// routers all name one core that another server holds all fail.
#[test]
fn per_core_servers_on_a_served_core_fail_with_config_error() {
    use grpc_compio::server::PerCoreServer;

    rt::test(|| async {
        let body = async {
            let held = Core::group(1).next().unwrap();
            let (addr, stop, first) = serving(on_core(&held, false)).await;
            let shared = held.clone();
            let per_core = PerCoreServer::start(2, "127.0.0.1:0".parse().unwrap(), move |_core| {
                on_core(&shared, false)
            })
            .await
            .unwrap();
            assert_core_taken(per_core.wait().await, 0);
            answers(addr).await;
            stop.fire();
            first.await.unwrap().unwrap();
        };
        #[cfg(not(compio_sim))]
        body.await;
        #[cfg(compio_sim)]
        {
            let process = compio_sim::process::Builder::new("server").cores(2);
            crate::common::on_process(process, body).join().await;
        }
    });
}

/// HTTP/3 checks first too: before binding UDP, and before the missing TLS
/// config would fail it with `Error::Tls`. compio only: compio-sim
/// simulates no `std` UDP socket.
#[cfg(all(feature = "http3", not(compio_sim)))]
#[test]
fn http3_on_a_served_core_fails_with_config_error() {
    rt::test(|| async {
        let core = Core::group(1).next().unwrap();
        let (addr, stop, first) = serving(on_core(&core, true)).await;
        assert_core_taken(on_core(&core, true).serve_http3(addr).await, 0);
        answers(addr).await;
        stop.fire();
        first.await.unwrap().unwrap();
    });
}
