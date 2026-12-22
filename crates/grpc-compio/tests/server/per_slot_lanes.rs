//! `PerSlot::serve(|slot| [servers…])`: several servers on every slot, each
//! on its own `listen` address. `PerSlot` sets the slot on each server,
//! binds each address on every slot (port 0: one port per server, shared by
//! the slots), and checks before anything serves that every slot runs the
//! same set of addresses.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::routing::Slot;
use grpc_compio::server::{Call, NamedService, PerSlot, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};

use super::slot_lanes::{ask, ask_at, h2_on, steer};
use crate::common::placements::{HashPlacement, shard_router};
use crate::common::{call, request};

/// Answers OK with its label (`slot/name`) in the status message.
struct Labeled(String);

impl Service for Labeled {
    async fn call(&self, _call: Call) -> Status {
        Status::ok(self.0.clone())
    }
}

/// Slot `slot`'s server named `name` on `addr`, routing by hash.
fn labeled(slot: &Slot, name: &str, addr: SocketAddr) -> Router {
    Server::builder()
        .listen(addr)
        .route_by(HashPlacement::new(slot.count()), shard_router)
        .fallback(Labeled(format!("{}/{name}", slot.id())))
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// An address on a port nothing holds now.
fn free_addr() -> SocketAddr {
    let probe = std::net::TcpListener::bind(any()).unwrap();
    probe.local_addr().unwrap()
}

fn expect_config(result: Result<grpc_compio::server::PerSlotServer, Error>, says: &str) {
    match result {
        Err(Error::Config(message)) => assert!(message.contains(says), "{message}"),
        Err(other) => panic!("expected Error::Config, got {other:?}"),
        Ok(server) => {
            server.shutdown();
            let _ = server.join();
            panic!("expected Error::Config ({says}), but the server started");
        }
    }
}

#[test]
fn two_servers_serve_on_every_slot() {
    let server = PerSlot::new(4)
        .serve(|slot| [labeled(&slot, "A", any()), labeled(&slot, "B", any())])
        .unwrap();
    let addrs = server.local_addrs().to_vec();
    assert_eq!(addrs.len(), 2);
    assert_ne!(addrs[0].port(), addrs[1].port());
    assert_eq!(server.local_addr(), Some(addrs[0]));
    rt::block_on(async {
        for (addr, name) in [(addrs[0], "A"), (addrs[1], "B")] {
            for slot in 0..4 {
                let status = ask_at(addr, slot, None).await;
                assert_eq!(status.message(), format!("{slot}/{name}"));
            }
        }
    });
    server.shutdown();
    server.join().unwrap();
}

/// A call for a key slot 2 owns, accepted on slot 0, is handed to slot 2's
/// server on the same port: `PerSlot` gave every server its slot.
#[test]
fn per_slot_sets_the_slot() {
    let server = PerSlot::new(3)
        .serve(|slot| [labeled(&slot, "A", any())])
        .unwrap();
    let addr = server.local_addrs()[0];
    let key = HashPlacement::new(3).key_on(2);
    rt::block_on(async {
        let status = ask_at(addr, 0, Some(key)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "2/A"));
    });
    let routed_in: Vec<u64> = server.stats().slots().map(|slot| slot.routed_in).collect();
    assert_eq!(routed_in, [0, 0, 1]);
    server.shutdown();
    server.join().unwrap();
}

#[test]
fn a_server_given_another_slot_is_config_error() {
    let other = Slot::group(1).next().unwrap();
    expect_config(
        PerSlot::new(2).serve(move |_slot| {
            [Server::builder()
                .slot(&other)
                .listen(any())
                .fallback(Labeled(String::new()))]
        }),
        "another slot",
    );
}

#[test]
fn a_server_without_listen_is_config_error() {
    expect_config(
        PerSlot::new(2).serve(|_slot| [Server::builder().fallback(Labeled(String::new()))]),
        "Server::listen",
    );
}

#[test]
fn duplicate_address_in_one_slot_is_config_error() {
    let addr = free_addr();
    expect_config(
        PerSlot::new(2).serve(move |slot| [labeled(&slot, "A", addr), labeled(&slot, "B", addr)]),
        "twice",
    );
}

#[test]
fn slots_returning_different_addresses_is_config_error() {
    let (a, b) = (free_addr(), free_addr());
    expect_config(
        PerSlot::new(2).serve(move |slot| {
            let addr = if slot.id().get() == 0 { a } else { b };
            [labeled(&slot, "X", addr)]
        }),
        "slot 1",
    );
    // Nothing kept either address.
    drop(std::net::TcpListener::bind(a).expect("a is free"));
    drop(std::net::TcpListener::bind(b).expect("b is free"));
}

/// Servers are matched by address, not by their place in the list.
#[test]
fn servers_match_by_address_not_order() {
    let (a, b) = (free_addr(), free_addr());
    let server = PerSlot::new(2)
        .serve(move |slot| {
            let (one, two) = (labeled(&slot, "A", a), labeled(&slot, "B", b));
            if slot.id().get() % 2 == 0 {
                vec![one, two]
            } else {
                vec![two, one]
            }
        })
        .unwrap();
    assert_eq!(server.local_addrs(), [a, b]);
    let key = HashPlacement::new(2).key_on(1);
    rt::block_on(async {
        for (addr, name) in [(a, "A"), (b, "B")] {
            for slot in 0..2 {
                assert_eq!(
                    ask_at(addr, slot, None).await.message(),
                    format!("{slot}/{name}")
                );
            }
            // A hand-off stays on its port.
            assert_eq!(
                ask_at(addr, 0, Some(key)).await.message(),
                format!("1/{name}")
            );
        }
    });
    server.shutdown();
    server.join().unwrap();
}

#[test]
fn port_zero_binds_one_port_per_server() {
    let server = PerSlot::new(3)
        .serve(|slot| [labeled(&slot, "A", any()), labeled(&slot, "B", any())])
        .unwrap();
    let addrs = server.local_addrs().to_vec();
    assert!(addrs.iter().all(|addr| addr.port() != 0), "{addrs:?}");
    assert_ne!(addrs[0].port(), addrs[1].port());
    rt::block_on(async {
        for (addr, name) in [(addrs[0], "A"), (addrs[1], "B")] {
            for slot in 0..3 {
                assert_eq!(
                    ask_at(addr, slot, None).await.message(),
                    format!("{slot}/{name}")
                );
            }
        }
    });
    server.shutdown();
    server.join().unwrap();
}

/// One server per slot behaves as it did before slots had lanes: claims,
/// hand-offs and steering.
#[test]
fn one_server_per_slot_behaves_as_before() {
    let server = PerSlot::new(2)
        .serve(|slot| [labeled(&slot, "A", any())])
        .unwrap();
    let addr = server.local_addr().unwrap();
    let key = HashPlacement::new(2).key_on(1);
    rt::block_on(async {
        // A plain connection, to whichever slot: the call runs on its owner.
        let mut send = crate::common::connect(addr).await;
        let status = ask(&mut send, Some(key)).await;
        assert_eq!((status.code(), status.message()), (Code::Ok, "1/A"));
        // Steered to slot 0, then handed to slot 1.
        assert_eq!(ask_at(addr, 0, Some(key)).await.message(), "1/A");
        // Steered to slot 1.
        assert_eq!(ask_at(addr, 1, None).await.message(), "1/A");
    });
    server.shutdown();
    server.join().unwrap();
}

/// Names a service, for the security-boundary test.
struct Named<const N: u8>(String);

impl NamedService for Named<0> {
    const NAME: &'static str = "test.Public";
}

impl NamedService for Named<1> {
    const NAME: &'static str = "test.Coord";
}

impl<const N: u8> Service for Named<N> {
    async fn call(&self, _call: Call) -> Status {
        Status::ok(self.0.clone())
    }
}

/// A call to the coordination service's path sent to the public port, for a
/// key another slot owns, is handed to that slot's public server, which has
/// no such service: it ends `Unimplemented`, never on the coordination
/// server. The same over a connection steered to the owner.
#[test]
fn a_hand_off_never_crosses_to_another_ports_services() {
    let server = PerSlot::new(2)
        .serve(|slot| {
            let route =
                || Server::builder().route_by(HashPlacement::new(slot.count()), shard_router);
            [
                route()
                    .listen(any())
                    .add_service(Named::<0>(format!("{}/public", slot.id()))),
                route()
                    .listen(any())
                    .add_service(Named::<1>(format!("{}/coord", slot.id()))),
            ]
        })
        .unwrap();
    let public = server.local_addrs()[0];
    let key = HashPlacement::new(2).key_on(1);
    rt::block_on(async {
        for at in [0, 1] {
            let (stream, _) = steer(public, at).await.expect("steered");
            let mut send = h2_on(stream).await;
            let key = key.to_string();
            let answer = call(
                &mut send,
                request("/test.Coord/Do", &[("shard-id", key.as_str())]),
                Bytes::new(),
            )
            .await;
            assert_eq!(answer.code(), Code::Unimplemented, "{:?}", answer.status());
        }
    });
    server.shutdown();
    server.join().unwrap();
}

/// Two `PerSlot` groups in one process, say a data plane and a control
/// plane, each on its own port and, on Linux, its own CPUs: both start and
/// shut down cleanly.
#[test]
fn two_per_slot_groups_in_one_process() {
    use grpc_compio::server::SlotPlacement;

    #[cfg(target_os = "linux")]
    let (data_cpus, control_cpus) = {
        let allowed = super::per_slot::allowed_cpus();
        if allowed.len() < 3 {
            (None, None)
        } else {
            (Some(vec![allowed[0], allowed[1]]), Some(vec![allowed[2]]))
        }
    };
    #[cfg(not(target_os = "linux"))]
    let (data_cpus, control_cpus): (Option<Vec<usize>>, Option<Vec<usize>>) = (None, None);
    let data = PerSlot::new(2);
    let data = match data_cpus {
        Some(cpus) => data.slot_placement(SlotPlacement::Explicit(cpus)),
        None => data,
    };
    let control = PerSlot::new(1);
    let control = match control_cpus {
        Some(cpus) => control.slot_placement(SlotPlacement::Explicit(cpus)),
        None => control,
    };
    let data = data.serve(|slot| [labeled(&slot, "data", any())]).unwrap();
    let control = control
        .serve(|slot| [labeled(&slot, "control", any())])
        .unwrap();
    rt::block_on(async {
        assert_eq!(
            ask_at(data.local_addrs()[0], 1, None).await.message(),
            "1/data"
        );
        assert_eq!(
            ask_at(control.local_addrs()[0], 0, None).await.message(),
            "0/control"
        );
    });
    data.shutdown();
    control.shutdown();
    data.join().unwrap();
    control.join().unwrap();
}

/// `start` is `serve` for a caller inside a runtime.
#[test]
fn start_serves_several_servers_too() {
    rt::test(|| async {
        let server = PerSlot::new(2)
            .start(|slot| [labeled(&slot, "A", any()), labeled(&slot, "B", any())])
            .await
            .unwrap();
        let addrs = server.local_addrs().to_vec();
        assert_eq!(ask_at(addrs[1], 1, None).await.message(), "1/B");
        server.shutdown();
        rt::timeout(Duration::from_secs(10), server.wait())
            .await
            .expect("stops")
            .unwrap();
    });
}

/// Two servers of a slot on one port, on different IPs, would share a
/// lane: refused before anything binds.
#[test]
fn one_port_on_two_ips_is_config_error() {
    let port = free_addr().port();
    expect_config(
        PerSlot::new(2).serve(move |slot| {
            [
                labeled(&slot, "A", SocketAddr::from(([127, 0, 0, 1], port))),
                labeled(&slot, "B", SocketAddr::from(([0, 0, 0, 0], port))),
            ]
        }),
        "port",
    );
}

/// Only slot 1's closure is wrong (a server without an address): the
/// start fails with its error, before anything serves.
#[test]
fn a_later_slots_bad_server_fails_the_start() {
    expect_config(
        PerSlot::new(2).serve(|slot| {
            if slot.id().get() == 1 {
                [Server::builder().fallback(Labeled(String::new()))]
            } else {
                [labeled(&slot, "A", any())]
            }
        }),
        "Server::listen",
    );
}

#[test]
fn a_closure_returning_no_servers_is_config_error() {
    expect_config(
        PerSlot::new(2).serve(|_slot| Vec::<Router>::new()),
        "no servers",
    );
}

/// Slot 1 returns one server where slot 0 returns two.
#[test]
fn slots_returning_different_numbers_of_servers_is_config_error() {
    let (a, b) = (free_addr(), free_addr());
    expect_config(
        PerSlot::new(2).serve(move |slot| {
            let mut servers = vec![labeled(&slot, "A", a)];
            if slot.id().get() == 0 {
                servers.push(labeled(&slot, "B", b));
            }
            servers
        }),
        "slot 1",
    );
}
