//! The health service on a `rt::sim::Cluster` node: open `Watch` streams
//! don't hold up the node's graceful shutdown.

use std::time::Duration;

use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::server::{Router, Server};
use grpc_compio::{Code, rt};
use grpc_compio_health::pb::HealthCheckRequest;
use grpc_compio_health::pb::health_check_response::ServingStatus as Wire;
use grpc_compio_health::{HealthClient, HealthReporter};

/// A node serving the health service alone.
async fn health_router(_node: NodeCx) -> Router {
    Server::builder().add_service(HealthReporter::new().service().into_server())
}

/// A node with `Watch` streams open shuts down gracefully at once: the
/// streams end `CANCELLED` as the shutdown starts, instead of holding it
/// until its grace runs out, which would end the node as a crash.
#[test]
fn open_watches_do_not_hold_a_graceful_shutdown() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(1)
            .start(health_router)
            .await
            .unwrap();
        let client = HealthClient::new(cluster[0].channel());
        let mut watches = Vec::new();
        for service in ["", "unknown.Service"] {
            let request = HealthCheckRequest {
                service: service.to_owned(),
            };
            let mut watch = client.watch(request).await.unwrap().into_inner();
            let first = watch.message().await.unwrap().expect("a status");
            assert_ne!(first.status, Wire::Unknown as i32, "{service:?}");
            watches.push(watch);
        }

        let started = rt::now();
        assert_eq!(cluster[0].shutdown(Duration::from_secs(30)).await, Ok(()));
        let took = rt::now() - started;
        assert!(took < Duration::from_secs(1), "the shutdown took {took:?}");
        for watch in &mut watches {
            let ended = watch.message().await.expect_err("the watch ends");
            assert_eq!(ended.code(), Code::Cancelled, "{ended:?}");
        }
    });
}
