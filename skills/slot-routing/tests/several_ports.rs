//! Several ports on one slot: every slot serves a public port and an
//! internal one, both routing by a `key` header, and both of a slot's
//! servers count into one counter per key that only that slot touches: the
//! slot's `local()` value, a `RefCell` with no locks. Calls for a key, on either port, all run on
//! the key's owner slot, on the server of the port they came in on.

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::SocketAddr;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::RouteKey;
use grpc_compio::server::{
    Call, Grpc, Mailbox, NamedService, Router, Server, Service, SlotContext, Slots,
};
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
#[derive(Default)]
struct Counters(RefCell<HashMap<u64, u64>>);

/// It takes messages from other slots too: here, to forget a key.
impl Mailbox for Counters {
    type Message = u64;

    async fn on_message(&self, _slot: &SlotContext<Self>, key: u64) {
        self.0.borrow_mut().remove(&key);
    }
}

/// Adds one to the call's key.
struct Counter {
    ran_on: String,
    slot: SlotContext<Counters>,
}

impl NamedService for Counter {
    const NAME: &'static str = "example.Counter";
}

impl Service for Counter {
    async fn call(&self, call: Call) -> Status {
        let (ran_on, slot) = (self.ran_on.clone(), self.slot.clone());
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Count>| async move {
                let key = req
                    .metadata()
                    .get("key")
                    .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                    .ok_or_else(|| Status::invalid_argument("no key"))?;
                // No `.await` while the borrow is held.
                let count = {
                    let mut counters = slot.local().0.borrow_mut();
                    let count = counters.entry(key).or_default();
                    *count += 1;
                    *count
                };
                Ok(Response::new(Count { ran_on, count }))
            })
            .await
    }
}

/// The server for `port` on each slot, on a port of the system's choice.
fn server(port: &'static str) -> impl Fn(SlotContext<Counters>) -> Router + Send + Sync {
    move |slot| {
        Server::builder()
            .listen(SocketAddr::from(([127, 0, 0, 1], 0)))
            .route_by(HashPlacement::new(slot.count()), by_header("key"))
            .add_service(Counter {
                ran_on: format!("{}/{port}", slot.id()),
                slot,
            })
    }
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
        let slots = Slots::new("counter", 2)
            .mailbox(|_slot| Counters::default())
            .add_server(server("public"))
            .add_server(server("internal"))
            .serve();
        slots.ready().await.unwrap();
        let (public, internal) = (slots.local_addrs()[0], slots.local_addrs()[1]);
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
        // From outside the slots, or from another slot: a message.
        slots.mailbox(1).mail(key).await.unwrap();
        while add(public, key).await.count != 1 {}
        slots.shutdown();
        slots.await.unwrap();
    });
}
