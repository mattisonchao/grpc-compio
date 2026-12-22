//! `rt::sim::Cluster`: nodes that serve, crash, restart, lose power, get
//! wiped, shut down gracefully and get partitioned, all replayed from the
//! seed.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::{Channel, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt::sim::{self, Cluster, ClusterError, NodeCx};
use grpc_compio::rt::{self, Elapsed};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, ConnectivityState, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Ask {
    /// How long the node takes to answer.
    #[prost(uint64, tag = "1")]
    pub(crate) sleep_ms: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Who {
    #[prost(uint64, tag = "1")]
    pub(crate) node: u64,
    #[prost(uint64, tag = "2")]
    pub(crate) slot: u64,
    #[prost(uint64, tag = "3")]
    pub(crate) boot: u64,
}

/// The server encodes `Who` and decodes `Ask`; the client the other way.
pub(crate) type ServerCodec = ProstCodec<Who, Ask>;
pub(crate) type ClientCodec = ProstCodec<Ask, Who>;

/// Answers with the node, slot and boot that built it, after the time the
/// caller asks for.
pub(crate) struct WhoService(Who);

impl NamedService for WhoService {
    const NAME: &'static str = "test.Who";
}

impl Service for WhoService {
    async fn call(&self, call: Call) -> Status {
        let who = self.0.clone();
        Grpc::new(ServerCodec::default())
            .unary(call, move |request: Request<Ask>| async move {
                rt::sleep(Duration::from_millis(request.get_ref().sleep_ms)).await;
                Ok(Response::new(who))
            })
            .await
    }
}

pub(crate) fn who_service(node: &NodeCx) -> WhoService {
    WhoService(Who {
        node: node.index() as u64,
        slot: node.slot() as u64,
        boot: u64::from(node.boot()),
    })
}

/// A factory serving [`WhoService`].
pub(crate) async fn router(node: NodeCx) -> grpc_compio::server::Router {
    Server::builder().add_service(who_service(&node))
}

pub(crate) async fn ask(
    channel: &Channel,
    sleep_ms: u64,
    timeout: Duration,
) -> Result<Who, Status> {
    let mut request = Request::new(Ask { sleep_ms });
    request.set_timeout(timeout);
    let response = Client::new(channel.clone())
        .unary(request, "/test.Who/Who", ClientCodec::default())
        .await?;
    Ok(response.into_inner())
}

pub(crate) async fn who(channel: &Channel) -> Result<Who, Status> {
    ask(channel, 0, Duration::from_secs(5)).await
}

#[test]
fn nodes_serve_on_their_names_and_channel_all_reaches_every_one() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(3)
            .name("kv")
            .port(7000)
            .start(router)
            .await
            .unwrap();
        assert_eq!(cluster.len(), 3);
        assert!(!cluster.is_empty());
        assert_eq!(cluster.nodes().len(), 3);
        assert_eq!(cluster.port(), 7000);
        assert!(cluster.node(3).is_none());
        assert!(cluster.channel(3).is_none());
        assert!(format!("{cluster:?}").contains("kv"));

        for (i, node) in cluster.nodes().iter().enumerate() {
            assert_eq!(node.index(), i);
            assert_eq!(node.name(), format!("kv-{i}"));
            assert_eq!(node.uri().to_string(), format!("http://kv-{i}:7000/"));
            assert_eq!(node.addr().ip(), node.machine().ip());
            assert_eq!(node.addr().port(), 7000);
            assert_eq!(node.process().machine(), node.machine());
            assert_eq!(node.boots(), 1);
            assert!(node.is_up() && node.is_serving());
            assert!(format!("{node:?}").contains(&format!("kv-{i}")));
            let answer = who(&cluster.channel(i).unwrap()).await.unwrap();
            assert_eq!(answer.node, i as u64);
            assert_eq!(answer.boot, 0);
        }

        let all = cluster.channel_all();
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..30 {
            seen.insert(who(&all).await.unwrap().node);
        }
        assert_eq!(seen, [0, 1, 2].into());
    });
}

#[test]
fn the_factory_sees_its_node_and_runs_again_at_every_boot() {
    rt::test(|| async {
        let seen: Rc<RefCell<Vec<(usize, u32)>>> = Rc::default();
        let cluster = Cluster::builder()
            .nodes(2)
            .name("cx")
            .start({
                let seen = seen.clone();
                move |node: NodeCx| {
                    let seen = seen.clone();
                    async move {
                        assert_eq!(node.peers(), ["cx-0", "cx-1"]);
                        assert_eq!(node.name(), node.peers()[node.index()]);
                        assert_eq!(node.peer_uri(1).unwrap().to_string(), "http://cx-1:50051/");
                        assert!(node.peer_uri(2).is_none());
                        assert_eq!(
                            node.addr(),
                            std::net::SocketAddr::new(node.machine().ip(), 50051)
                        );
                        assert_eq!(node.slot(), 0);
                        assert!(format!("{node:?}").contains(node.name()));
                        seen.borrow_mut().push((node.index(), node.boot()));
                        router(node).await
                    }
                }
            })
            .await
            .unwrap();
        cluster[1].restart();
        cluster[1].serving().await;
        assert_eq!(cluster[1].boots(), 2);
        let mut seen = seen.borrow().clone();
        seen.sort();
        assert_eq!(seen, [(0, 0), (1, 0), (1, 1)]);
        assert_eq!(who(&cluster[1].channel()).await.unwrap().boot, 1);
    });
}

#[test]
fn a_killed_node_is_down_until_it_restarts() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(2).start(router).await.unwrap();
        let channel = cluster[0].channel();
        assert_eq!(who(&channel).await.unwrap().boot, 0);

        cluster[0].kill();
        assert!(!cluster[0].is_up());
        assert!(!cluster[0].is_serving());
        let down = ask(&channel, 0, Duration::from_secs(1)).await.unwrap_err();
        assert!(
            matches!(down.code(), Code::Unavailable | Code::DeadlineExceeded),
            "{down:?}"
        );
        // The other node doesn't notice.
        assert_eq!(who(&cluster[1].channel()).await.unwrap().node, 1);

        cluster[0].restart();
        cluster[0].serving().await;
        assert_eq!(cluster[0].boots(), 2);
        let back = rt::timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(who) = who(&channel).await {
                    return who;
                }
                rt::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(back.boot, 1);
    });
}

#[test]
fn power_loss_and_a_wiped_disk_keep_the_node_down_until_power_on() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let node = cluster[0].clone();

        // Powering on a machine that is up changes nothing.
        node.power_on();
        assert_eq!(node.boots(), 1);

        node.power_off();
        assert!(!node.is_up());
        assert!(!compio_sim::machine::is_up(node.machine()));
        node.power_on();
        node.serving().await;
        assert_eq!(node.boots(), 2);

        node.wipe();
        assert!(!node.is_up());
        node.power_on();
        node.serving().await;
        assert_eq!(node.boots(), 3);
        assert_eq!(who(&node.channel()).await.unwrap().boot, 2);
    });
}

#[test]
fn a_graceful_shutdown_lets_calls_in_flight_finish() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = cluster[0].channel();
        let slow = rt::spawn({
            let channel = channel.clone();
            async move { ask(&channel, 2_000, Duration::from_secs(60)).await }
        });
        // Let the call reach the node.
        rt::sleep(Duration::from_millis(500)).await;
        assert_eq!(cluster[0].shutdown(Duration::from_secs(30)).await, Ok(()));
        assert!(!cluster[0].is_up());
        assert_eq!(slow.await.unwrap().unwrap().node, 0);
        // A node that is down shuts down at once.
        assert_eq!(cluster[0].shutdown(Duration::from_secs(1)).await, Ok(()));

        cluster[0].restart();
        cluster[0].serving().await;
        assert_eq!(cluster[0].boots(), 2);
    });
}

#[test]
fn a_channel_leaves_ready_when_its_node_starts_a_graceful_shutdown() {
    // The node's GOAWAY takes the connection out of use at once, though a
    // call is still in flight on it, as gRPC C++ does: the channel doesn't
    // stay READY until that call ends (#205).
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();
        assert_eq!(channel.state(false), ConnectivityState::Ready);
        let slow = rt::spawn({
            let channel = channel.clone();
            async move { ask(&channel, 5_000, Duration::from_secs(60)).await }
        });
        // Let the call reach the node.
        rt::sleep(Duration::from_millis(500)).await;
        let changed = rt::spawn({
            let channel = channel.clone();
            async move {
                let state = channel
                    .wait_for_state_change(ConnectivityState::Ready)
                    .await;
                (state, rt::now())
            }
        });
        let start = rt::now();
        assert_eq!(cluster[0].shutdown(Duration::from_secs(30)).await, Ok(()));
        let (state, at) = changed.await.unwrap();
        assert_ne!(state, ConnectivityState::Ready);
        assert!(
            at - start < Duration::from_secs(1),
            "left READY {:?} after the shutdown began, not at its GOAWAY",
            at - start
        );
        assert_eq!(slow.await.unwrap().unwrap().node, 0);
    });
}

#[test]
fn a_shutdown_whose_calls_outlast_the_grace_ends_as_a_crash() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = cluster[0].channel();
        let slow = rt::spawn({
            let channel = channel.clone();
            async move { ask(&channel, 60_000, Duration::from_secs(120)).await }
        });
        rt::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            cluster[0].shutdown(Duration::from_secs(1)).await,
            Err(Elapsed)
        );
        assert!(!cluster[0].is_up());
        let cut = slow.await.unwrap().unwrap_err();
        assert_ne!(cut.code(), Code::Ok);
    });
}

#[test]
fn partitions_cut_nodes_off_until_they_heal() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(2).start(router).await.unwrap();
        let short = Duration::from_secs(2);
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();

        cluster.isolate(&cluster[0]);
        let cut = ask(&channel, 0, short).await.unwrap_err();
        assert_eq!(cut.code(), Code::DeadlineExceeded, "{cut:?}");
        cluster.heal_all();
        who(&channel).await.unwrap();

        // From the test body (outside any process) to node 1.
        cluster.partition(&cluster[1], compio_sim::net::Group::outside());
        assert!(ask(&cluster[1].channel(), 0, short).await.is_err());
        cluster.heal(cluster[1].clone(), compio_sim::net::Group::outside());
        who(&cluster[1].channel()).await.unwrap();
    });
}

#[test]
fn clients_run_on_machines_of_their_own() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(2)
            .name("db")
            .start(router)
            .await
            .unwrap();
        let short = Duration::from_secs(2);

        // A client cut off from node 0 still reaches node 1.
        let client = cluster.spawn_client("client", {
            let (uri0, uri1) = (cluster[0].uri(), cluster[1].uri());
            async move {
                let to = |uri: http::Uri| {
                    grpc_compio::client::Endpoint::try_from(uri)
                        .unwrap()
                        .connect_lazy()
                };
                let (zero, one) = (to(uri0), to(uri1));
                who(&zero).await.unwrap();
                rt::sleep(Duration::from_secs(1)).await;
                // Cut by now.
                let cut = ask(&zero, 0, short).await.is_err();
                (cut, who(&one).await.unwrap().node)
            }
        });
        assert!(format!("{client:?}").contains("Client"));
        assert_ne!(client.machine(), cluster[0].machine());
        assert_eq!(client.process().machine(), client.machine());
        rt::sleep(Duration::from_millis(500)).await;
        cluster.partition(&client, &cluster[0]);
        assert_eq!(client.join().await, (true, 1));
        cluster.heal_all();

        // Cut from the clients only: the test body and the spawned clients.
        cluster.isolate_from_clients(&cluster[1]);
        assert!(ask(&cluster[1].channel(), 0, short).await.is_err());
        cluster.heal_all();
        who(&cluster[1].channel()).await.unwrap();
    });
}

#[test]
fn added_latency_slows_every_call() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();
        cluster.add_latency(
            &cluster[0],
            compio_sim::net::Group::outside(),
            Duration::from_millis(300),
        );
        let start = rt::now();
        who(&channel).await.unwrap();
        // A request and its response, each delayed.
        assert!(rt::now() - start >= Duration::from_millis(600));
        cluster.heal_all();
    });
}

#[test]
fn every_slot_of_a_node_builds_and_serves_its_own_router() {
    rt::test(|| async {
        let slots: Rc<RefCell<Vec<usize>>> = Rc::default();
        let cluster = Cluster::builder()
            .nodes(1)
            .slots(3)
            .start({
                let slots = slots.clone();
                move |node: NodeCx| {
                    slots.borrow_mut().push(node.slot());
                    router(node)
                }
            })
            .await
            .unwrap();
        assert!(cluster[0].is_serving());
        let mut built = slots.borrow().clone();
        built.sort();
        assert_eq!(built, [0, 1, 2]);
        who(&cluster[0].channel()).await.unwrap();

        cluster[0].restart();
        cluster[0].serving().await;
        assert_eq!(slots.borrow().len(), 6);
        assert_eq!(cluster[0].shutdown(Duration::from_secs(5)).await, Ok(()));
    });
}

#[test]
fn nodes_spread_over_datacenters() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(4)
            .datacenters(2)
            .start(router)
            .await
            .unwrap();
        let dc = |i: usize| cluster[i].machine().datacenter();
        assert_ne!(dc(0), dc(1));
        assert_eq!(dc(0), dc(2));
        assert_eq!(dc(1), dc(3));
    });
}

#[test]
fn builder_mistakes_are_errors() {
    rt::test(|| async {
        let start =
            |builder: sim::ClusterBuilder| async move { builder.start(router).await.unwrap_err() };
        let b = Cluster::builder;
        assert!(matches!(start(b().nodes(0)).await, ClusterError::NoNodes));
        assert!(matches!(start(b().slots(0)).await, ClusterError::NoSlots));
        assert!(matches!(start(b().port(0)).await, ClusterError::NoPort));
        assert!(matches!(
            start(b().datacenters(0)).await,
            ClusterError::Datacenters(0)
        ));
        assert!(matches!(
            start(b().datacenters(257)).await,
            ClusterError::Datacenters(257)
        ));
        assert!(matches!(
            start(b().nodes(255)).await,
            ClusterError::TooManyNodes {
                nodes: 255,
                datacenters: 1
            }
        ));
        // A second cluster of the same name.
        Cluster::builder()
            .nodes(1)
            .name("dup")
            .start(router)
            .await
            .unwrap();
        let error = start(b().name("dup")).await;
        assert!(
            matches!(&error, ClusterError::NameTaken(name) if name == "dup"),
            "{error:?}"
        );
        assert!(error.to_string().contains("dup-0 names a machine already"));
        for name in ["", "1kv", "kv_0", "kv.0"] {
            let error = start(b().name(name)).await;
            assert!(
                matches!(&error, ClusterError::InvalidName(n) if n == name),
                "{error:?}"
            );
            assert!(error.to_string().contains("can't name nodes"));
        }
    });
}

#[test]
fn a_cluster_starts_only_in_a_simulation() {
    let start = std::pin::pin!(Cluster::builder().start(router));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match std::future::Future::poll(start, &mut cx) {
        std::task::Poll::Ready(Err(error)) => {
            assert!(matches!(error, ClusterError::NotSimulated), "{error:?}");
        }
        _ => panic!("expected NotSimulated"),
    }
}

/// A node that can't listen fails the simulation, naming the node.
#[test]
fn a_node_that_cant_listen_fails_the_simulation() {
    let error = panic_of(|| {
        let mut sim = compio_sim::Builder::new().seed(1).build().unwrap();
        let _ = sim.block_on(async {
            let _ = Cluster::builder()
                .nodes(1)
                .name("taken")
                .start(|node: NodeCx| async move {
                    // Something else holds the port, without SO_REUSEPORT.
                    let any =
                        std::net::SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), 50051);
                    std::mem::forget(rt::TcpListener::bind(any).await.unwrap());
                    router(node).await
                })
                .await;
        });
    });
    assert!(
        error.contains("taken-0") && error.contains("can't listen"),
        "{error}"
    );
}

/// A server that fails fails the simulation, naming the node.
#[test]
fn a_node_whose_server_fails_fails_the_simulation() {
    use crate::placements::{HashPlacement, shard_router};

    let error = panic_of(|| {
        let mut sim = compio_sim::Builder::new().seed(1).build().unwrap();
        let _ = sim.block_on(async {
            let _ = Cluster::builder()
                .nodes(1)
                .name("broken")
                .start(|node: NodeCx| async move {
                    // route_by without slot: the server refuses to serve.
                    Server::builder()
                        .route_by(HashPlacement::new(1), shard_router)
                        .add_service(who_service(&node))
                })
                .await;
        });
    });
    assert!(
        error.contains("broken-0") && error.contains("stopped serving"),
        "{error}"
    );
}

/// The building blocks for compio-sim's `TestSpec`: `serve` as a class's
/// `main`, `channel_to` for the workload.
#[test]
fn serve_and_channel_to_run_a_spec_cluster() {
    use compio_sim::workload::{
        ClusterSpec, SpecTest, TestSpec, Workload, WorkloadCx, WorkloadResult,
    };

    struct Calls;

    impl Workload for Calls {
        fn name(&self) -> String {
            "Calls".into()
        }

        async fn start(&mut self, cx: &WorkloadCx) -> WorkloadResult {
            let peers: Vec<String> = (0..cx.processes("kv").len())
                .map(|i| format!("kv-{i}"))
                .collect();
            let channel = sim::channel_to(&peers, 7001)?;
            let mut seen = std::collections::BTreeSet::new();
            while seen.len() < peers.len() {
                if let Ok(who) = who(&channel).await {
                    seen.insert(who.node);
                }
            }
            Ok(())
        }
    }

    fn spec() -> TestSpec {
        TestSpec::new()
            .cluster(ClusterSpec::new().class(
                "kv",
                2..=3,
                sim::serve(7001, |member: compio_sim::workload::Member| async move {
                    Server::builder().add_service(WhoService(Who {
                        node: member.index() as u64,
                        slot: 0,
                        boot: 0,
                    }))
                }),
            ))
            .workload(Calls)
            .duration(Duration::from_secs(60))
    }

    compio_sim::runner::Config::default()
        .seeds(0..8)
        .run_test("serve_and_channel_to", &SpecTest(spec));
    assert!(sim::channel_to(&["not a host".to_owned()], 1).is_err());
}

/// The message of the panic `f` ends with.
fn panic_of(f: impl FnOnce()) -> String {
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_err();
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}
