//! Slot routing over HTTP/3 on one port (`PerSlot` with `Server::http3(true)`): calls hop to
//! the slot that owns their key wherever the kernel put the connection, and the
//! owner slot is named in the response, also when the response is Trailers-Only
//! (an error before any message).

use crate::certs;
use crate::common;
use crate::common::placements::{HashPlacement, shard_router};

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{self, Server};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The slot that answered.
    #[prost(uint32, tag = "1")]
    slot: u32,
}

type Codec = ProstCodec<Msg, Msg>;

struct Shard {
    slot: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        match call.path() {
            "/test.Shard/Where" => {
                Grpc::new(Codec::default())
                    .unary(
                        call,
                        move |_req| async move { Ok(Response::new(Msg { slot })) },
                    )
                    .await
            }
            // Fails before any message: a Trailers-Only response.
            "/test.Shard/Fail" => Status::failed_precondition(format!("slot {slot}")),
            _ => Status::unimplemented("no such method"),
        }
    }
}

fn keyed(key: u64) -> Request<Msg> {
    let mut req = Request::new(Msg::default());
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req
}

#[test]
fn http3_calls_hop_and_name_their_owner_even_when_trailers_only() {
    let n = 3;
    rt::test(|| {
        common::with_slots(n, async move {
            // Made in the run: every run of a seed draws the same entropy.
            let pki = certs::Pki::new();
            let tls = pki.server();
            let server = server::PerSlot::new(n)
                .serve(move |slot| {
                    [Server::builder()
                        .listen("127.0.0.1:0".parse().unwrap())
                        .http3(true)
                        .tls_config(tls.clone())
                        .unwrap()
                        .route_by(HashPlacement::new(n as u32), shard_router)
                        .add_service(Shard {
                            slot: slot.id().get(),
                        })]
                })
                .unwrap();
            let addr = server.local_addr().unwrap();
            let placement = HashPlacement::new(n as u32);
            let endpoint = Endpoint::from_shared(format!("https://{addr}"))
                .unwrap()
                .http3(true)
                .tls_config(pki.client())
                .unwrap();
            let client = Client::new(endpoint.connect_lazy());
            for owner in 0..n as u32 {
                let key = placement.key_on(owner);
                let reply = client
                    .unary(keyed(key), "/test.Shard/Where", Codec::default())
                    .await
                    .unwrap();
                let hint = reply.metadata().get("compio-owner-slot").unwrap();
                assert_eq!(hint.to_str().unwrap(), owner.to_string());
                assert_eq!(reply.into_inner().slot, owner, "ran on its owner");

                let status = client
                    .unary(keyed(key), "/test.Shard/Fail", Codec::default())
                    .await
                    .unwrap_err();
                assert_eq!(status.code(), Code::FailedPrecondition);
                assert_eq!(status.message(), format!("slot {owner}"));
                let hint = status.metadata().get("compio-owner-slot").unwrap();
                assert_eq!(hint.to_str().unwrap(), owner.to_string(), "Trailers-Only");
            }
            client.inner().close();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}
