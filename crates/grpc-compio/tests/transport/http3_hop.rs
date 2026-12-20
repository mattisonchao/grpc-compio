//! Core routing over HTTP/3 on one port (`serve_per_core_http3`): calls hop
//! to the core that owns their key wherever the kernel put the connection,
//! and the owner core is named in the response, also when the response is
//! Trailers-Only (an error before any message). Runs on compio-sim too, on
//! the cores of a simulated process.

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
    /// The core that answered.
    #[prost(uint32, tag = "1")]
    core: u32,
}

type Codec = ProstCodec<Msg, Msg>;

struct Shard {
    core: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        match call.path() {
            "/test.Shard/Where" => {
                Grpc::new(Codec::default())
                    .unary(
                        call,
                        move |_req| async move { Ok(Response::new(Msg { core })) },
                    )
                    .await
            }
            // Fails before any message: a Trailers-Only response.
            "/test.Shard/Fail" => Status::failed_precondition(format!("core {core}")),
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
        common::with_cores(n, async move {
            // Made in the run: every run of a seed draws the same entropy.
            let pki = certs::Pki::new();
            let tls = pki.server();
            let server =
                server::serve_per_core_http3(n, "127.0.0.1:0".parse().unwrap(), move |core| {
                    Server::builder()
                        .tls_config(tls.clone())
                        .unwrap()
                        .core(&core)
                        .route_by(HashPlacement::new(n as u32), shard_router)
                        .add_service(Shard {
                            core: core.id().get(),
                        })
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
                let hint = reply.metadata().get("compio-owner-core").unwrap();
                assert_eq!(hint.to_str().unwrap(), owner.to_string());
                assert_eq!(reply.into_inner().core, owner, "ran on its owner");

                let status = client
                    .unary(keyed(key), "/test.Shard/Fail", Codec::default())
                    .await
                    .unwrap_err();
                assert_eq!(status.code(), Code::FailedPrecondition);
                assert_eq!(status.message(), format!("core {owner}"));
                let hint = status.metadata().get("compio-owner-core").unwrap();
                assert_eq!(hint.to_str().unwrap(), owner.to_string(), "Trailers-Only");
            }
            client.inner().close();
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}
