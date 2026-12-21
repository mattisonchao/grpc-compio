//! Steered calls on routing per-core servers: they run on their owner core, over HTTP/2 and HTTP/3, and wait for ready while the core is not steered.

use super::*;

/// Names the core that answered, on a routing per-core server.
struct Owner {
    core: u32,
}

impl NamedService for Owner {
    const NAME: &'static str = "test.Steer";
}

impl Service for Owner {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Msg>| async move {
                let port = req.remote_addr().map_or(0, |addr| addr.port());
                Ok(Response::new(Msg {
                    value: i64::from(port),
                    core,
                }))
            })
            .await
    }
}

/// Against grpc-compio's own steering server: `serve_per_core` with
/// `route_by`, all cores on one port.
#[test]
fn a_routing_per_core_server_serves_steered_calls_on_their_owner() {
    use common::placements::{HashPlacement, shard_router};
    use grpc_compio::routing::Core;
    use grpc_compio::server::serve_per_core;

    let n = 3u32;
    rt::test(|| {
        common::with_cores(n as usize, async move {
            let server =
                serve_per_core(n as usize, "127.0.0.1:0".parse().unwrap(), |core: Core| {
                    Server::builder()
                        .core(&core)
                        .route_by(HashPlacement::new(core.count()), shard_router)
                        .add_service(Owner {
                            core: core.id().get(),
                        })
                })
                .unwrap();
            let addr = server.local_addr().unwrap();
            let placement = HashPlacement::new(n);
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let channel = CoreAwareChannel::new(endpoint).route_by(shard_router);
            let c = Client::new(channel.clone());
            for owner in 0..n {
                let key = placement.key_on(owner);
                // The ordinary connection lands on whichever core the
                // kernel picks: the call hops there unless that is its
                // owner, and the answer names the owner either way.
                let first = call(&c, key, 0).await.unwrap();
                assert_eq!(first.core, owner);
                assert_eq!(first.hint, Some(owner));
                // Then its calls come on a connection steered to the owner.
                let steered = until_steered(&c, key).await;
                assert_eq!(steered.core, owner);
                assert_ne!(steered.conn, first.conn, "a connection of its own");
            }
            channel.shutdown();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn a_wait_for_ready_call_waits_on_the_ordinary_connection_while_its_core_is_not_steered() {
    use std::cell::Cell;

    use grpc_compio::client::service_config::ServiceConfig;

    rt::test(|| async {
        // Core 1's steered connection never comes up.
        let mut front = Front::start(2, plain, &[(1, Answer::Refuse)]).await;
        let config = r#"{"methodConfig": [
                {"name": [{"service": "test.Steer"}], "waitForReady": true}
            ]}"#
        .parse::<ServiceConfig>()
        .unwrap();
        let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
            .unwrap()
            .service_config(config);
        let channel = CoreAwareChannel::new(endpoint).route_by(by_shard);
        let c = Client::new(channel.clone());
        // The channel learns that core 1 owns key 1.
        assert_eq!(call(&c, 1, 0).await.unwrap().hint, Some(1));
        // Core 0, behind the ordinary connection, goes away: nothing is
        // ready for key 1.
        let backend = front.backends.remove(0);
        let addr = backend.addr;
        backend.shutdown().await;
        let done = Rc::new(Cell::new(false));
        let finished = done.clone();
        let waiting = rt::spawn(async move {
            let answered = call(&c, 1, 0).await;
            finished.set(true);
            answered
        });
        rt::sleep(Duration::from_millis(500)).await;
        assert!(!done.get(), "the call waits for ready, never failing fast");
        // Core 0 comes back on its address, and the call goes through.
        let listener = common::rebind(addr).await;
        let stop = common::Trigger::default();
        let mut server = Server::builder();
        let router = server.add_service(Backend { core: 0 });
        let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
        let answered = rt::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the call ends once core 0 is back")
            .unwrap()
            .unwrap();
        assert_eq!((answered.core, answered.hint), (0, Some(1)));
        channel.shutdown();
        front.backends.insert(
            0,
            common::Running {
                addr,
                stop,
                serving,
            },
        );
        front.stop().await;
    });
}

/// Over HTTP/3, against `serve_per_core_http3` with `route_by`: the steered
/// connection's first Initial names the owner core, which the server's
/// reuseport program routes it to.
///
/// Linux only: the reuseport program is classic BPF on Linux. Elsewhere the
/// server can't route datagrams by connection ID, so a steered connection
/// lands on a hashed core and its calls hop (the documented fallback), and
/// this test's "calls move to a steered connection" never holds.
#[cfg(all(feature = "tls", feature = "http3", target_os = "linux"))]
#[test]
fn http3_calls_are_steered_to_their_owner_core() {
    use common::placements::{HashPlacement, shard_router};
    use grpc_compio::server::serve_per_core_http3;

    let n = 3u32;
    rt::test(|| {
        common::with_cores(n as usize, async move {
            // Made in the run: every run of a seed draws the same entropy.
            let pki = crate::certs::Pki::new();
            let tls = pki.server();
            let server =
                serve_per_core_http3(n as usize, "127.0.0.1:0".parse().unwrap(), move |core| {
                    Server::builder()
                        .tls_config(tls.clone())
                        .unwrap()
                        .core(&core)
                        .route_by(HashPlacement::new(core.count()), shard_router)
                        .add_service(Owner {
                            core: core.id().get(),
                        })
                })
                .unwrap();
            let addr = server.local_addr().unwrap();
            let placement = HashPlacement::new(n);
            let endpoint = Endpoint::from_shared(format!("https://{addr}"))
                .unwrap()
                .http3(true)
                .tls_config(pki.client())
                .unwrap();
            let channel = CoreAwareChannel::new(endpoint).route_by(shard_router);
            let c = Client::new(channel.clone());
            for owner in 0..n {
                let key = placement.key_on(owner);
                let first = call(&c, key, 0).await.unwrap();
                assert_eq!((first.core, first.hint), (owner, Some(owner)));
                let steered = until_steered(&c, key).await;
                assert_eq!(steered.core, owner);
                for _ in 0..5 {
                    let again = call(&c, key, 0).await.unwrap();
                    assert_eq!((again.core, again.hint), (owner, None), "stays steered");
                }
            }
            channel.shutdown();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}
