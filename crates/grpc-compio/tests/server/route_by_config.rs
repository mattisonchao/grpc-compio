//! `Server::route_by` on a server without slots is a setup mistake: serving
//! returns `Error::Config` before it binds or accepts anything, instead of
//! panicking.

use crate::common;

use common::placements::{HashPlacement, shard_router};
use grpc_compio::server::{Call, Listener, ListenerOptions, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Status, rt};

struct Okay;

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

fn routed_without_slots() -> Router {
    Server::builder()
        .route_by(HashPlacement::new(2), shard_router)
        .fallback(Okay)
}

fn assert_config_error(result: Result<(), Error>) {
    match result {
        Err(Error::Config(message)) => assert!(
            message.contains("route_by") && message.contains("Slots"),
            "the message names both: {message}"
        ),
        other => panic!("expected Error::Config, got {other:?}"),
    }
}

/// Before it binds: an address in use still gives the configuration error.
#[test]
fn route_by_without_slots_is_a_config_error() {
    rt::test(|| async {
        let taken = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = taken.local_addr().unwrap();
        assert_config_error(routed_without_slots().listen(addr).serve().await);
        let stopped = std::future::ready(());
        let served = routed_without_slots()
            .listener(taken)
            .serve_with_shutdown(stopped);
        assert_config_error(served.await);
    });
}

/// HTTP/3 checks the settings first too: before binding UDP, and before the
/// missing TLS config would fail it with `Error::Tls`.
#[cfg(feature = "http3")]
#[test]
fn http3_with_route_by_and_no_slots_is_a_config_error() {
    rt::test(|| async {
        let any = "127.0.0.1:0".parse().unwrap();
        let http3: [fn(Server) -> Server; 2] = [|s| s.http3(true), |s| s.http3_only(true)];
        for http3 in http3 {
            let router = http3(Server::builder().listen(any))
                .route_by(HashPlacement::new(2), shard_router)
                .fallback(Okay);
            assert_config_error(router.serve().await);
        }
    });
}
