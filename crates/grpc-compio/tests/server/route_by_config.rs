//! `Server::route_by` without `Server::slot` is a setup mistake: serving
//! returns `Error::Config` before it binds or accepts anything, instead of
//! panicking.

use crate::common;

use common::placements::{HashPlacement, shard_router};
use grpc_compio::routing::Slot;
use grpc_compio::server::{Call, Listener, ListenerOptions, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Status, rt};

struct Okay;

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

fn routed_without_slot() -> Router {
    Server::builder()
        .route_by(HashPlacement::new(2), shard_router)
        .fallback(Okay)
}

fn assert_config_error(result: Result<(), Error>) {
    match result {
        Err(Error::Config(message)) => assert!(
            message.contains("route_by") && message.contains("slot"),
            "the message names both settings: {message}"
        ),
        other => panic!("expected Error::Config, got {other:?}"),
    }
}

#[test]
fn serve_fails_with_config_error_when_route_by_has_no_slot() {
    rt::test(|| async {
        // The check comes before binding: an address in use still gives the
        // configuration error, not a bind error.
        let taken = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = taken.local_addr().unwrap();
        assert_config_error(routed_without_slot().serve_at(addr).await);
        assert_config_error(
            routed_without_slot()
                .serve_at_with_shutdown(addr, std::future::pending())
                .await,
        );
    });
}

#[test]
fn serve_with_listener_fails_with_config_error_when_route_by_has_no_slot() {
    rt::test(|| async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        assert_config_error(
            routed_without_slot()
                .serve_with_listener(listener, std::future::pending())
                .await,
        );
    });
}

#[test]
fn route_by_with_slot_serves() {
    rt::test(|| async {
        let slot = Slot::group(1).next().unwrap();
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let router = Server::builder()
            .slot(&slot)
            .route_by(HashPlacement::new(1), shard_router)
            .fallback(Okay);
        // Shuts down at once: the settings pass the check.
        router
            .serve_with_listener(listener, std::future::ready(()))
            .await
            .unwrap();
    });
}

/// HTTP/3 checks the settings first too: before binding UDP, and before the
/// missing TLS config would fail it with `Error::Tls`.
#[cfg(feature = "http3")]
#[test]
fn serve_http3_fails_with_config_error_when_route_by_has_no_slot() {
    rt::test(|| async {
        let addr = "127.0.0.1:0".parse().unwrap();
        assert_config_error(routed_without_slot().serve_http3(addr).await);
        assert_config_error(routed_without_slot().serve_with_http3(addr).await);
    });
}
