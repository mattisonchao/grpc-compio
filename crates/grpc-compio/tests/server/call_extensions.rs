//! What the server keeps in a call's extensions fits the room they start
//! with, three values. A fourth makes the map grow, which costs every call
//! another allocation.

use crate::common;

use common::placements::{HashPlacement, shard_router};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Count {
    #[prost(uint64, tag = "1")]
    values: u64,
}

/// Answers with the number of values its request's extensions hold.
struct Counter;

impl NamedService for Counter {
    const NAME: &'static str = "test.Counter";
}

impl Service for Counter {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(ProstCodec::<Count, Count>::default());
        grpc.unary(call, |request: Request<Count>| async move {
            assert!(request.deadline().is_some() && request.authority().is_some());
            let values = request.extensions().len() as u64;
            Ok(Response::new(Count { values }))
        })
        .await
    }
}

/// With a deadline and an authority, for a call that runs on the slot it
/// arrived on and for one handed to another slot.
#[test]
fn a_calls_extensions_need_not_grow() {
    rt::test(|| async {
        let (handle, addrs) = common::on_own_ports(2, |slot| {
            Server::builder()
                .route_by(HashPlacement::new(slot.count()), shard_router)
                .add_service(Counter)
        })
        .await;
        let mut send = common::connect(addrs[0]).await;
        for owner in [0, 1] {
            let key = HashPlacement::new(2).key_on(owner).to_string();
            let head = [("shard-id", key.as_str()), ("grpc-timeout", "1M")];
            let request = common::request("/test.Counter/Count", &head);
            let body = common::framed_msg(&Count::default());
            let answer = common::call(&mut send, request, body).await;
            assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
            let values = answer.decoded::<Count>()[0].values;
            assert!(
                values <= 3,
                "{values} values for a call run on slot {owner}"
            );
        }
        drop(send);
        common::stop_slots(handle).await;
    });
}
