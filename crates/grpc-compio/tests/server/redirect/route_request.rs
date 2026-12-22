//! What a router sees of a call (`RouteRequest`), on the server and on a
//! `SlotAwareChannel`.

use super::*;

use grpc_compio::routing::{Route, RouteRequest};

/// What the routers saw: each call's authority, service and path.
static SEEN: Mutex<Vec<(Option<String>, String, String)>> = Mutex::new(Vec::new());

/// Records the call, then routes it by its `shard-id`.
fn recording(req: &RouteRequest<'_>) -> Route {
    SEEN.lock().unwrap().push((
        req.authority().map(str::to_owned),
        req.service().to_owned(),
        req.path().to_owned(),
    ));
    shard_router(req)
}

/// The client's router and the server's see the same service and path, and
/// the authority the call carries: the endpoint's on the client, the
/// `:authority` on the server.
#[test]
fn routers_see_the_service_path_and_authority() {
    fn per_slot(slot: Slot) -> [grpc_compio::server::Router; 1] {
        [Server::builder()
            .listen("127.0.0.1:0".parse().unwrap())
            .route_by(HashPlacement::new(slot.count()), recording)
            .add_service(Shard {
                slot: slot.id().get(),
            })]
    }

    let server = grpc_compio::server::PerSlot::new(2)
        .serve(per_slot)
        .unwrap();
    let addr = server.local_addr().unwrap();
    rt::block_on(async {
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .authority("db.example".parse().unwrap());
        let channel = SlotAwareChannel::new(endpoint).route_by(recording);
        let c = Client::new(channel.clone());
        c.unary(keyed(msg(0), 3), "/test.Shard/Where", Codec::default())
            .await
            .unwrap();
        channel.shutdown();
    });
    server.shutdown();
    server.join().unwrap();
    let seen = SEEN.lock().unwrap();
    let expected = (
        Some("db.example".to_owned()),
        "test.Shard".to_owned(),
        "/test.Shard/Where".to_owned(),
    );
    // Once on the client, once on the server's accepting slot.
    assert_eq!(*seen, vec![expected.clone(), expected]);
}
