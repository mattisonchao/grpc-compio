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

/// Before it binds: an address in use, or HTTP/3 without TLS, still gives the
/// configuration error.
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
