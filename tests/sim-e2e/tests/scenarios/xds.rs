//! `grpc_compio_xds::sim::ControlPlane`: xDS clients follow clusters,
//! localities and endpoints that change mid-run.

use std::collections::BTreeMap;
use std::time::Duration;

use grpc_compio::client::{Channel, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status, rt};

use grpc_compio_xds::sim::{ControlPlane, Locality};

#[derive(Clone, PartialEq, prost::Message)]
struct Node {
    #[prost(uint64, tag = "1")]
    index: u64,
}

/// Answers with the index of its node.
struct Who(u64);

impl NamedService for Who {
    const NAME: &'static str = "test.Who";
}

impl Service for Who {
    async fn call(&self, call: Call) -> Status {
        let index = self.0;
        Grpc::new(ProstCodec::<Node, Node>::default())
            .unary(call, move |_: Request<Node>| async move {
                Ok(Response::new(Node { index }))
            })
            .await
    }
}

async fn backends(n: usize) -> Cluster {
    Cluster::builder()
        .nodes(n)
        .name("be")
        .start(
            |node: NodeCx| async move { Server::builder().add_service(Who(node.index() as u64)) },
        )
        .await
        .unwrap()
}

async fn who(channel: &Channel) -> Result<u64, Status> {
    let mut request = Request::new(Node { index: 0 });
    request.set_timeout(Duration::from_secs(2));
    let response = Client::new(channel.clone())
        .unary(
            request,
            "/test.Who/Who",
            ProstCodec::<Node, Node>::default(),
        )
        .await?;
    Ok(response.into_inner().index)
}

/// Which backends answer `calls` calls, and how often.
async fn spread(channel: &Channel, calls: usize) -> BTreeMap<u64, usize> {
    let mut seen = BTreeMap::new();
    for _ in 0..calls {
        if let Ok(index) = who(channel).await {
            *seen.entry(index).or_default() += 1;
        }
    }
    seen
}

/// Calls until exactly the backends in `want` answer.
async fn until_only(channel: &Channel, want: &[u64]) {
    let settled = rt::timeout(Duration::from_secs(120), async {
        loop {
            let seen = spread(channel, 4 * want.len()).await;
            if seen.keys().copied().eq(want.iter().copied()) {
                return;
            }
            rt::sleep(Duration::from_millis(200)).await;
        }
    });
    assert!(settled.await.is_ok(), "never settled on {want:?}");
}

async fn plane() -> ControlPlane {
    let plane = ControlPlane::start("xds").await.unwrap();
    plane.service("svc", "c");
    plane
}

#[test]
fn a_drained_priority_falls_back_to_the_next() {
    rt::test(|| async {
        let be = backends(2).await;
        let plane = plane().await;
        plane.set_endpoints(
            "c",
            [
                Locality::new("a").priority(0).endpoint(&be[0]),
                Locality::new("b").priority(1).endpoint(&be[1]),
            ],
        );
        let channel = plane.channel("svc").unwrap();
        until_only(&channel, &[0]).await;

        assert!(plane.drain_locality("c", "a"));
        until_only(&channel, &[1]).await;
        assert!(!plane.drain_locality("c", "nowhere"));
        plane.set_endpoints(
            "c",
            [
                Locality::new("a").priority(0).endpoint(&be[0]),
                Locality::new("b").priority(1).endpoint(&be[1]),
            ],
        );
        until_only(&channel, &[0]).await;
    });
}

#[test]
fn a_crashed_priority_fails_over() {
    rt::test(|| async {
        let be = backends(2).await;
        let plane = plane().await;
        plane.set_endpoints(
            "c",
            [
                Locality::new("a").priority(0).endpoint(be[0].addr()),
                Locality::new("b").priority(1).endpoint(be[1].addr()),
            ],
        );
        let channel = plane.channel("svc").unwrap();
        until_only(&channel, &[0]).await;
        be[0].kill();
        until_only(&channel, &[1]).await;
    });
}

#[test]
fn endpoints_and_locality_weights_change_mid_run() {
    rt::test(|| async {
        let be = backends(3).await;
        let plane = plane().await;
        plane.set_endpoints(
            "c",
            [
                Locality::new("a").endpoint(&be[0]).endpoint(&be[1]),
                Locality::new("b").endpoint(&be[2]),
            ],
        );
        let channel = plane.channel("svc").unwrap();
        until_only(&channel, &[0, 1, 2]).await;

        assert!(plane.remove_endpoint("c", &be[0]));
        assert!(!plane.remove_endpoint("c", &be[0]));
        until_only(&channel, &[1, 2]).await;

        // Zone b nine times zone a: most calls go to node 2.
        let share_of_2 = |seen: BTreeMap<u64, usize>| {
            let total: usize = seen.values().sum();
            *seen.get(&2).unwrap_or(&0) as f64 / total.max(1) as f64
        };
        let even = share_of_2(spread(&channel, 200).await);
        assert!(plane.reweight("c", "b", 9));
        assert!(!plane.reweight("c", "nowhere", 9));
        assert!(!plane.reweight("nope", "b", 9));
        rt::sleep(Duration::from_secs(1)).await;
        let heavy = share_of_2(spread(&channel, 200).await);
        assert!(heavy > even + 0.2, "node 2 took {even:.2}, then {heavy:.2}");
    });
}

#[test]
fn clients_keep_their_config_while_the_control_plane_is_down() {
    rt::test(|| async {
        let be = backends(2).await;
        let plane = plane().await;
        plane.lb_policy("c", "round_robin");
        plane.set_endpoints("c", [Locality::new("a").endpoint(&be[0])]);
        let channel = plane.channel("svc").unwrap();
        until_only(&channel, &[0]).await;

        plane.node().kill();
        rt::sleep(Duration::from_secs(5)).await;
        assert_eq!(who(&channel).await.unwrap(), 0);
        // Changes made while it is down reach the clients once it is back.
        plane.set_endpoints("c", [Locality::new("a").endpoint(&be[1])]);
        plane.node().restart();
        until_only(&channel, &[1]).await;

        assert!(plane.bootstrap().contains("xds-0:18000"));
        assert!(format!("{plane:?}").contains("svc"));
    });
}
