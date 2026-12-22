//! Several ports on one slot: every slot serves a public port and an
//! internal one, both routing by a `key` header, and both of a slot's
//! servers count into one counter per key that only that slot touches: an
//! `Rc<RefCell<..>>`, no locks. Calls for a key, on either port, all run on
//! the key's owner slot, on the server of the port they came in on.

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{RouteKey, Slot};
use grpc_compio::server::{Call, Grpc, NamedService, PerSlot, Router, Server, Service};
use grpc_compio::{Request, Response, Status, rt};
use skill_slot_routing::{HashPlacement, by_header};

#[derive(Clone, PartialEq, prost::Message)]
struct Count {
    /// The answer: the slot and port that ran the call.
    #[prost(string, tag = "1")]
    ran_on: String,
    /// The key's count after the call.
    #[prost(uint64, tag = "2")]
    count: u64,
}

type Codec = ProstCodec<Count, Count>;

/// One slot's state, shared by its servers on every port.
type Counters = Rc<RefCell<HashMap<u64, u64>>>;

/// Adds one to the call's key.
struct Counter {
    ran_on: String,
    counters: Counters,
}

impl NamedService for Counter {
    const NAME: &'static str = "example.Counter";
}

impl Service for Counter {
    async fn call(&self, call: Call) -> Status {
        let (ran_on, counters) = (self.ran_on.clone(), self.counters.clone());
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Count>| async move {
                let key = req
                    .metadata()
                    .get("key")
                    .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                    .ok_or_else(|| Status::invalid_argument("no key"))?;
                // No `.await` while the borrow is held.
                let count = {
                    let mut counters = counters.borrow_mut();
                    let count = counters.entry(key).or_default();
                    *count += 1;
                    *count
                };
                Ok(Response::new(Count { ran_on, count }))
            })
            .await
    }
}

/// Slot `slot`'s server for `port` on `addr`.
fn server(slot: &Slot, port: &str, addr: SocketAddr, counters: &Counters) -> Router {
    Server::builder()
        .listen(addr)
        .route_by(HashPlacement::new(slot.count()), by_header("key"))
        .add_service(Counter {
            ran_on: format!("{}/{port}", slot.id()),
            counters: counters.clone(),
        })
}

async fn add(addr: SocketAddr, key: u64) -> Count {
    let client = Client::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy(),
    );
    let mut req = Request::new(Count::default());
    req.metadata_mut()
        .insert("key", key.to_string().parse().unwrap());
    let reply = client
        .unary(req, "/example.Counter/Add", Codec::default())
        .await
        .unwrap()
        .into_inner();
    client.inner().close();
    reply
}

#[test]
fn both_ports_of_a_slot_share_its_state() {
    rt::test(|| async {
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let server = PerSlot::new(2)
            .start(move |slot| {
                // Made on the slot's own thread: never crosses threads.
                let counters = Counters::default();
                [
                    server(&slot, "public", any, &counters),
                    server(&slot, "internal", any, &counters),
                ]
            })
            .await
            .unwrap();
        let (public, internal) = (server.local_addrs()[0], server.local_addrs()[1]);
        let key = (0..)
            .find(|&key| HashPlacement::new(2).owner(RouteKey::from(key)).get() == 1)
            .unwrap();
        let mut count = 0;
        for _ in 0..3 {
            for (addr, port) in [(public, "public"), (internal, "internal")] {
                count += 1;
                // Whichever slot accepts it, the call runs on the owner,
                // on the server of its own port, and counts on.
                let reply = add(addr, key).await;
                assert_eq!(reply.ran_on, format!("1/{port}"));
                assert_eq!(reply.count, count);
            }
        }
        server.shutdown();
        server.wait().await.unwrap();
    });
}
