//! Serving on several cores with real threads (compio only).
#![cfg(not(grpc_compio_sim))]

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::CoreId;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Server, serve_per_core};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

/// Answers with the name of the thread that ran the handler, and the core
/// the service was built for.
struct WhoAmI {
    core: CoreId,
}

impl NamedService for WhoAmI {
    const NAME: &'static str = "test.WhoAmI";
}

impl Service for WhoAmI {
    async fn call(&self, call: Call) -> Status {
        let core = self.core.get();
        Grpc::new(ProstCodec::<Msg, Msg>::default())
            .unary(call, |_req| async move {
                let thread = std::thread::current().name().unwrap_or("?").to_owned();
                Ok(Response::new(Msg {
                    text: format!("{thread}/{core}"),
                }))
            })
            .await
    }
}

#[test]
fn calls_spread_across_cores_and_stay_on_their_core() {
    let server = serve_per_core(4, "127.0.0.1:0".parse().unwrap(), |core| {
        Server::builder().add_service(WhoAmI { core: core.id() })
    })
    .unwrap();
    let addr = server
        .local_addr()
        .expect("serve_per_core has a shared address");
    let seen = Arc::new(Mutex::new(HashSet::new()));
    rt::block_on({
        let seen = seen.clone();
        async move {
            // Many connections, so the kernel spreads them across sockets.
            for _ in 0..64 {
                let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
                let client = Client::new(endpoint.connect_lazy());
                let reply = client
                    .unary(
                        Request::new(Msg::default()),
                        "/test.WhoAmI/Ask",
                        ProstCodec::<Msg, Msg>::default(),
                    )
                    .await
                    .unwrap()
                    .into_inner()
                    .text;
                // The handler runs on the thread of the core its service
                // was built for.
                let (thread, core) = reply.split_once('/').unwrap();
                assert_eq!(thread, format!("grpc-compio-core-{core}"));
                seen.lock().unwrap().insert(reply);
                client.inner().close();
            }
        }
    });
    if cfg!(target_os = "linux") {
        assert!(
            seen.lock().unwrap().len() > 1,
            "connections reached several cores: {seen:?}"
        );
    }
    server.shutdown();
    server.join().unwrap();
}

#[test]
fn port_in_use_fails_at_once() {
    let a = serve_per_core(2, "127.0.0.1:0".parse().unwrap(), |core| {
        assert_eq!(core.count(), 2);
        Server::builder().add_service(WhoAmI { core: core.id() })
    })
    .unwrap();
    // A plain listener (without SO_REUSEPORT) on the same port fails.
    assert!(std::net::TcpListener::bind(a.local_addr().unwrap()).is_err());
    a.shutdown();
    a.join().unwrap();
}

#[test]
fn listeners_of_your_own_have_no_shared_address() {
    let server = grpc_compio::server::serve_per_core_with(2, |core| async move {
        let listener = grpc_compio::server::Listener::bind(
            "127.0.0.1:0".parse().unwrap(),
            grpc_compio::server::ListenerOptions::new(),
        )
        .await?;
        let router = Server::builder().add_service(WhoAmI { core: core.id() });
        Ok((router, listener))
    })
    .unwrap();
    assert_eq!(server.local_addr(), None);
    server.shutdown();
    server.join().unwrap();
}
