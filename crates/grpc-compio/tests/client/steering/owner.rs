//! Steered calls on routing per-slot servers: they run on their owner slot, over HTTP/2 and HTTP/3, and wait for ready while the slot is not steered.

use super::*;

/// Names the slot that answered, on a routing per-slot server.
struct Owner {
    slot: u32,
}

impl NamedService for Owner {
    const NAME: &'static str = "test.Steer";
}

impl Service for Owner {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Msg>| async move {
                let port = req.remote_addr().map_or(0, |addr| addr.port());
                Ok(Response::new(Msg {
                    value: i64::from(port),
                    slot,
                }))
            })
            .await
    }
}

/// Against grpc-compio's own steering server: `PerSlot::serve` with
/// `route_by`, all slots on one port.
#[test]
fn a_routing_per_slot_server_serves_steered_calls_on_their_owner() {
    use common::placements::{HashPlacement, shard_router};
    use grpc_compio::routing::Slot;
    use grpc_compio::server::PerSlot;

    let n = 3u32;
    rt::test(|| {
        common::with_slots(n as usize, async move {
            let server = PerSlot::new(n as usize)
                .serve(|slot: Slot| {
                    [Server::builder()
                        .listen("127.0.0.1:0".parse().unwrap())
                        .route_by(HashPlacement::new(slot.count()), shard_router)
                        .add_service(Owner {
                            slot: slot.id().get(),
                        })]
                })
                .unwrap();
            let addr = server.local_addr().unwrap();
            let placement = HashPlacement::new(n);
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let channel = SlotAwareChannel::new(endpoint).route_by(shard_router);
            let c = Client::new(channel.clone());
            for owner in 0..n {
                let key = placement.key_on(owner);
                // The ordinary connection lands on whichever slot the
                // kernel picks: the call hops there unless that is its
                // owner, and the answer names the owner either way.
                let first = call(&c, key, 0).await.unwrap();
                assert_eq!(first.slot, owner);
                assert_eq!(first.hint, Some(owner));
                // Then its calls come on a connection steered to the owner.
                let steered = until_steered(&c, key).await;
                assert_eq!(steered.slot, owner);
                assert_ne!(steered.conn, first.conn, "a connection of its own");
            }
            channel.shutdown();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn a_wait_for_ready_call_waits_on_the_ordinary_connection_while_its_slot_is_not_steered() {
    use std::cell::Cell;

    use grpc_compio::client::service_config::ServiceConfig;

    rt::test(|| async {
        // Slot 1's steered connection never comes up.
        let mut front = Front::start(2, plain, &[(1, Answer::Refuse)]).await;
        let config = r#"{"methodConfig": [
                {"name": [{"service": "test.Steer"}], "waitForReady": true}
            ]}"#
        .parse::<ServiceConfig>()
        .unwrap();
        let endpoint = Endpoint::from_shared(format!("http://{}", front.addr))
            .unwrap()
            .service_config(config);
        let channel = SlotAwareChannel::new(endpoint).route_by(by_shard);
        let c = Client::new(channel.clone());
        // The channel learns that slot 1 owns key 1.
        assert_eq!(call(&c, 1, 0).await.unwrap().hint, Some(1));
        // Slot 0, behind the ordinary connection, goes away: nothing is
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
        // Slot 0 comes back on its address, and the call goes through.
        let listener = front.ports[0].listener().await;
        let stop = common::Trigger::default();
        let mut server = Server::builder();
        let router = server.add_service(Backend { slot: 0 });
        let serving = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let answered = rt::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the call ends once slot 0 is back")
            .unwrap()
            .unwrap();
        assert_eq!((answered.slot, answered.hint), (0, Some(1)));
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

/// Over HTTP/3, against `PerSlot` with `Server::http3(true)` with `route_by`: the steered
/// connection's first Initial names the owner slot, which the server's
/// reuseport program routes it to.
///
/// Linux only: the reuseport program is classic BPF on Linux. Elsewhere the
/// server can't route datagrams by connection ID, so a steered connection
/// lands on a hashed slot and its calls hop (the documented fallback), and
/// this test's "calls move to a steered connection" never holds.
#[cfg(all(feature = "tls", feature = "http3", target_os = "linux"))]
#[test]
fn http3_calls_are_steered_to_their_owner_slot() {
    use common::placements::{HashPlacement, shard_router};
    use grpc_compio::server::PerSlot;

    let n = 3u32;
    rt::test(|| {
        common::with_slots(n as usize, async move {
            // Made in the run: every run of a seed draws the same entropy.
            let pki = crate::certs::Pki::new();
            let tls = pki.server();
            let server = PerSlot::new(n as usize)
                .serve(move |slot| {
                    [Server::builder()
                        .listen("127.0.0.1:0".parse().unwrap())
                        .http3(true)
                        .tls_config(tls.clone())
                        .unwrap()
                        .route_by(HashPlacement::new(slot.count()), shard_router)
                        .add_service(Owner {
                            slot: slot.id().get(),
                        })]
                })
                .unwrap();
            let addr = server.local_addr().unwrap();
            let placement = HashPlacement::new(n);
            let endpoint = Endpoint::from_shared(format!("https://{addr}"))
                .unwrap()
                .http3(true)
                .tls_config(pki.client())
                .unwrap();
            let channel = SlotAwareChannel::new(endpoint).route_by(shard_router);
            let c = Client::new(channel.clone());
            for owner in 0..n {
                let key = placement.key_on(owner);
                let first = call(&c, key, 0).await.unwrap();
                assert_eq!((first.slot, first.hint), (owner, Some(owner)));
                let steered = until_steered(&c, key).await;
                assert_eq!(steered.slot, owner);
                for _ in 0..5 {
                    let again = call(&c, key, 0).await.unwrap();
                    assert_eq!((again.slot, again.hint), (owner, None), "stays steered");
                }
            }
            channel.shutdown();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

/// `to_slot`: an application that keeps its own table of which slot owns
/// what sends every call to the slot it names, on the connection steered
/// there, with no router and no hints on the channel. Until that connection
/// is ready, calls take the ordinary connection and the server hands them
/// on; a slot the server doesn't have never fails a call.
#[test]
fn to_slot_sends_every_call_on_the_slots_steered_connection() {
    use common::placements::{HashPlacement, shard_router};
    use grpc_compio::routing::Slot;
    use grpc_compio::server::PerSlot;

    let n = 3u32;
    rt::test(|| {
        common::with_slots(n as usize, async move {
            let server = PerSlot::new(n as usize)
                .serve(|slot: Slot| {
                    [Server::builder()
                        .listen("127.0.0.1:0".parse().unwrap())
                        .route_by(HashPlacement::new(slot.count()), shard_router)
                        .add_service(Owner {
                            slot: slot.id().get(),
                        })]
                })
                .unwrap();
            let addr = server.local_addr().unwrap();
            // The application's table says slot 2 owns `key`.
            let key = HashPlacement::new(n).key_on(2);
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let channel = SlotAwareChannel::new(endpoint);
            let to_two = Client::new(channel.to_slot(SlotId::new(2)));
            // The first calls take the ordinary connection and hop to slot
            // 2, which names itself; then they come on the steered
            // connection and need no hop.
            let steered = until_steered(&to_two, key).await;
            assert_eq!(steered.slot, 2);
            for _ in 0..20 {
                let answered = call(&to_two, key, 0).await.unwrap();
                assert_eq!((answered.slot, answered.hint), (2, None));
                assert_eq!(answered.conn, steered.conn, "the one steered connection");
            }
            // The channel itself has no router: its calls take the
            // ordinary connection, and it learned nothing.
            assert_eq!(channel.cached_slot(RouteKey::from(key)), None);
            let plain = call(&Client::new(channel.clone()), key, 0).await.unwrap();
            assert_eq!((plain.slot, plain.hint), (2, Some(2)));
            assert_ne!(plain.conn, steered.conn);
            // A slot the server doesn't have: calls take the ordinary
            // connection, and never fail.
            let to_nine = Client::new(channel.to_slot(SlotId::new(9)));
            for _ in 0..10 {
                assert_eq!(call(&to_nine, key, 0).await.unwrap().slot, 2);
                rt::sleep(Duration::from_millis(5)).await;
            }
            channel.shutdown();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}
