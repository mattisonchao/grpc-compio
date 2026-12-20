//! #120's acceptance: a 3-node example service whose crash and restart
//! replay exactly from the seed (`just sim-test` checks every seed twice).
//!
//! Each node keeps an in-memory map. A client writes keys round-robin over
//! the nodes and retries what fails; node 1 crashes in the middle and
//! restarts with an empty map.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::Grpc as Client;
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Put {
    #[prost(uint64, tag = "1")]
    key: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Stored {
    #[prost(uint64, tag = "1")]
    node: u64,
    #[prost(uint64, tag = "2")]
    boot: u64,
    /// The keys this node holds after the put.
    #[prost(uint64, tag = "3")]
    held: u64,
}

struct Kv {
    node: NodeCx,
    map: RefCell<BTreeMap<u64, ()>>,
}

impl NamedService for Kv {
    const NAME: &'static str = "example.Kv";
}

impl Service for Kv {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Stored, Put>::default())
            .unary(call, |request: Request<Put>| async move {
                // Some work, so calls are in flight when the node crashes.
                rt::sleep(Duration::from_millis(5)).await;
                let mut map = self.map.borrow_mut();
                map.insert(request.get_ref().key, ());
                Ok(Response::new(Stored {
                    node: self.node.index() as u64,
                    boot: u64::from(self.node.boot()),
                    held: map.len() as u64,
                }))
            })
            .await
    }
}

#[test]
fn a_three_node_kv_replays_a_crash_and_a_restart() {
    rt::test(|| async {
        let cluster = Cluster::builder()
            .nodes(3)
            .name("kv")
            .start(|node: NodeCx| async move {
                Server::builder().add_service(Kv {
                    node,
                    map: RefCell::default(),
                })
            })
            .await
            .unwrap();
        let client = Client::new(cluster.channel_all());
        let log: Rc<RefCell<Vec<Stored>>> = Rc::default();

        let writer = rt::spawn({
            let log = log.clone();
            async move {
                for key in 0..120 {
                    // About 10 s of writes: long enough for the channel to
                    // reconnect to node 1 after its restart.
                    rt::sleep(Duration::from_millis(80)).await;
                    // Retry until a node takes it.
                    loop {
                        let mut put = Request::new(Put { key });
                        put.set_timeout(Duration::from_secs(1));
                        let codec = ProstCodec::<Put, Stored>::default();
                        match client.unary(put, "/example.Kv/Put", codec).await {
                            Ok(stored) => break log.borrow_mut().push(stored.into_inner()),
                            Err(_) => rt::sleep(Duration::from_millis(50)).await,
                        }
                    }
                }
            }
        });

        rt::sleep(Duration::from_millis(100)).await;
        cluster[1].kill();
        rt::sleep(Duration::from_millis(500)).await;
        cluster[1].restart();
        cluster[1].serving().await;
        writer.await.unwrap();

        let log = log.borrow();
        assert_eq!(log.len(), 120);
        assert_eq!(cluster[1].boots(), 2);
        // The restarted node started over with an empty map, and took
        // writes again.
        let after: Vec<_> = log.iter().filter(|s| s.node == 1 && s.boot == 1).collect();
        assert!(!after.is_empty(), "node 1 took no writes after its restart");
        assert!(after[0].held == 1, "node 1 kept its memory across a crash");
    });
}
