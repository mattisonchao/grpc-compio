//! ALTS end to end: a channel and a server secured by `AltsClient` and
//! `AltsServer`, both handshaking through the fake handshaker service, with
//! calls over the record protocol.

use std::net::SocketAddr;
use std::time::Duration;

use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{AuthInfo, BearerToken};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, Listener, ListenerOptions, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};
use grpc_compio_alts::{AltsClient, AltsContext, AltsError, AltsServer, pb};

#[path = "support/fake_handshaker.rs"]
mod fake_handshaker;

use fake_handshaker::{
    ATTRIBUTE, DEFAULT_CLIENT_ACCOUNT, DEFAULT_SERVER_ACCOUNT, FakeHandshaker, Faults,
    RECORD_PROTOCOL,
};

// --- The service ------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
struct Echo {
    #[prost(bytes = "vec", tag = "1")]
    payload: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Seen {
    /// The ALTS context, as the handler found it.
    #[prost(message, optional, tag = "1")]
    context: Option<pb::AltsContext>,
    #[prost(string, tag = "2")]
    auth: String,
    #[prost(string, tag = "3")]
    authorization: String,
    #[prost(string, tag = "4")]
    attribute: String,
}

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        match call.path() {
            "/test.Svc/Who" => {
                Grpc::new(ProstCodec::<Seen, Echo>::default())
                    .unary(call, |req: Request<Echo>| async move {
                        let context = AltsContext::from_request(&req);
                        let auth = req.auth_info().expect("servers know");
                        Ok(Response::new(Seen {
                            context: context.map(AltsContext::to_proto),
                            auth: format!("{:?}/{:?}", auth.auth_type(), auth.security_level()),
                            authorization: req
                                .metadata()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or_default()
                                .to_owned(),
                            attribute: context
                                .and_then(|c| c.peer_attribute(ATTRIBUTE.0))
                                .unwrap_or_default()
                                .to_owned(),
                        }))
                    })
                    .await
            }
            "/test.Svc/Echo" => {
                Grpc::new(ProstCodec::<Echo, Echo>::default())
                    .unary(call, |req: Request<Echo>| async move {
                        Ok(Response::new(req.into_inner()))
                    })
                    .await
            }
            "/test.Svc/Chat" => {
                Grpc::new(ProstCodec::<Echo, Echo>::default())
                    .streaming(
                        call,
                        |req: Request<grpc_compio::codec::Streaming<Echo>>| async move {
                            let echoed = req.into_inner().map(|m| m);
                            Ok(Response::new(echoed))
                        },
                    )
                    .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

// --- Harness ----------------------------------------------------------------

/// A fake handshaker serving on its own port, and its address.
async fn handshaker(fake: &FakeHandshaker) -> SocketAddr {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Server::builder()
        .connection_gate(fake.gate())
        .add_service(fake.service());
    rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();
    addr
}

/// An ALTS server for `Svc`, handshaking through the service at `hs`.
async fn alts_server(hs: SocketAddr) -> SocketAddr {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let alts = AltsServer::new()
        .handshaker_service_address(hs.to_string())
        .unwrap();
    let router = Server::builder()
        .handshaker_with(move || alts.clone())
        .unwrap()
        .add_service(Svc);
    rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();
    addr
}

fn alts_channel(server: SocketAddr, alts: AltsClient) -> Channel {
    Endpoint::from_shared(format!("http://{server}"))
        .unwrap()
        .handshaker_with(move || alts.clone())
        .unwrap()
        .connect_lazy()
}

fn client_to(hs: SocketAddr) -> AltsClient {
    AltsClient::new()
        .handshaker_service_address(format!("http://{hs}"))
        .unwrap()
}

async fn who(channel: &Channel) -> Result<Seen, Status> {
    Client::new(channel.clone())
        .unary(
            Request::new(Echo::default()),
            "/test.Svc/Who",
            ProstCodec::<Echo, Seen>::default(),
        )
        .await
        .map(Response::into_inner)
}

async fn echo(channel: &Channel, payload: Vec<u8>) -> Result<Vec<u8>, Status> {
    Client::new(channel.clone())
        .unary(
            Request::new(Echo { payload }),
            "/test.Svc/Echo",
            ProstCodec::<Echo, Echo>::default(),
        )
        .await
        .map(|r| r.into_inner().payload)
}

// --- Tests ------------------------------------------------------------------

#[test]
fn calls_go_over_alts_and_handlers_see_the_peer() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let hs = handshaker(&fake).await;
        let server = alts_server(hs).await;
        let channel = alts_channel(server, client_to(hs));
        let seen = who(&channel).await.unwrap();
        assert_eq!(seen.auth, "Alts/PrivacyAndIntegrity");
        assert_eq!(seen.attribute, ATTRIBUTE.1);
        let context = seen.context.expect("an ALTS context");
        assert_eq!(context.peer_service_account, DEFAULT_CLIENT_ACCOUNT);
        assert_eq!(context.local_service_account, DEFAULT_SERVER_ACCOUNT);
        assert_eq!(context.application_protocol, "grpc");
        assert_eq!(context.record_protocol, RECORD_PROTOCOL);
        assert_eq!(
            context.security_level,
            i32::from(pb::SecurityLevel::IntegrityAndPrivacy)
        );
        let versions = context.peer_rpc_versions.expect("peer RPC versions");
        assert_eq!(
            versions.max_rpc_version.map(|v| (v.major, v.minor)),
            Some((2, 1))
        );
        assert_eq!(fake.calls(), 2, "one handshake each side");
    });
}

#[test]
fn large_and_streaming_messages_cross_many_frames() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let hs = handshaker(&fake).await;
        let server = alts_server(hs).await;
        let channel = alts_channel(server, client_to(hs).max_frame_size(16 * 1024));
        let big: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        assert_eq!(echo(&channel, big.clone()).await.unwrap(), big);

        let outbound = futures_util::stream::iter((0..50u8).map(|i| Echo {
            payload: vec![i; 10_000],
        }));
        let mut replies = Client::new(channel.clone())
            .streaming(
                Request::new(outbound),
                "/test.Svc/Chat",
                ProstCodec::<Echo, Echo>::default(),
            )
            .await
            .unwrap()
            .into_inner();
        let mut count = 0u8;
        while let Some(reply) = replies.message().await.unwrap() {
            assert_eq!(reply.payload, vec![count; 10_000]);
            count += 1;
        }
        assert_eq!(count, 50);
        let start = fake
            .requests()
            .into_iter()
            .find_map(|r| match r.req_oneof {
                Some(pb::handshaker_req::ReqOneof::ClientStart(start)) => Some(start),
                _ => None,
            })
            .expect("a client start");
        assert_eq!(start.max_frame_size, 16 * 1024, "the size asked for");
        assert_eq!(start.target_name, server.to_string());
    });
}

#[test]
fn bearer_tokens_go_over_alts() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let hs = handshaker(&fake).await;
        let server = alts_server(hs).await;
        let alts = client_to(hs);
        let channel = Endpoint::from_shared(format!("http://{server}"))
            .unwrap()
            .handshaker_with(move || alts.clone())
            .unwrap()
            .call_credentials(BearerToken::new("t0ken").unwrap())
            .connect_lazy();
        assert_eq!(who(&channel).await.unwrap().authorization, "Bearer t0ken");
    });
}

#[test]
fn a_peer_outside_the_target_accounts_is_refused() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let hs = handshaker(&fake).await;
        let server = alts_server(hs).await;
        let channel = alts_channel(
            server,
            client_to(hs).target_service_account("someone-else@fake.iam.gserviceaccount.com"),
        );
        let refused = who(&channel).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
        assert!(refused.message().contains("ALTS handshake"), "{refused:?}");

        let allowed = alts_channel(
            server,
            client_to(hs)
                .target_service_account("someone-else@fake.iam.gserviceaccount.com")
                .target_service_account(DEFAULT_SERVER_ACCOUNT),
        );
        assert!(who(&allowed).await.is_ok(), "any of the targets will do");
    });
}

#[test]
fn a_failing_handshaker_fails_the_dial() {
    rt::test(|| async {
        let fake = FakeHandshaker::with_faults(Faults {
            status_at: Some((0, 7, "permission denied by the fake".into())),
            ..Faults::default()
        });
        let hs = handshaker(&fake).await;
        let server = alts_server(hs).await;
        let channel = alts_channel(server, client_to(hs));
        let failed = who(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        assert!(
            failed.message().contains("permission denied by the fake"),
            "{failed:?}"
        );
    });
}

#[test]
fn an_unreachable_handshaker_fails_the_dial() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let hs = handshaker(&fake).await;
        let server = alts_server(hs).await;
        // Nothing listens on port 1.
        let channel = alts_channel(
            server,
            AltsClient::new()
                .handshaker_service_address("127.0.0.1:1")
                .unwrap(),
        );
        let started = rt::now();
        let failed = rt::timeout(Duration::from_secs(60), who(&channel))
            .await
            .expect("the dial gives up")
            .unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        assert!(rt::now() - started < Duration::from_secs(60));
    });
}

#[test]
fn without_google_cloud_the_default_handshaker_is_refused() {
    let on_google_cloud = rt::on_the_real_disk(|| {
        std::fs::read_to_string("/sys/class/dmi/id/product_name")
            .is_ok_and(|n| n.trim().starts_with("Google"))
    });
    if on_google_cloud {
        return;
    }
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let hs = handshaker(&fake).await;
        let server = alts_server(hs).await;
        let channel = alts_channel(server, AltsClient::new());
        let failed = who(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        assert!(
            failed.message().contains("ALTS needs Google Cloud"),
            "{failed:?}"
        );
        assert_eq!(fake.calls(), 0, "the server never heard from the client");
    });
}

#[test]
fn settings_are_checked_and_kept_in_bounds() {
    assert!(matches!(
        AltsClient::new().handshaker_service_address("http://[::1"),
        Err(AltsError::InvalidHandshakerAddress { .. })
    ));
    assert!(
        AltsServer::new()
            .handshaker_service_address("http://[::1")
            .is_err()
    );
    // Out-of-range values are clamped, not refused; zero handshakes means one.
    let client = AltsClient::new()
        .max_frame_size(0)
        .max_concurrent_handshakes(0)
        .handshaker_endpoint(Endpoint::from_static("http://127.0.0.1:9"));
    let server = AltsServer::new()
        .max_frame_size(usize::MAX)
        .max_concurrent_handshakes(0)
        .handshaker_endpoint(Endpoint::from_static("http://127.0.0.1:9"));
    let shown = format!("{client:?} {server:?}");
    assert!(shown.contains("max_frame_size: 16384"), "{shown}");
    assert!(shown.contains("max_frame_size: 1048576"), "{shown}");
    assert!(shown.contains("max_concurrent_handshakes: 1"), "{shown}");
    assert_eq!(
        <AltsClient as grpc_compio::transport::ClientHandshaker>::AUTH_INFO,
        AuthInfo::ALTS
    );
}

#[test]
fn handshakes_on_a_core_share_one_connection_to_the_handshaker() {
    rt::test(|| async {
        // One fake per side, so each side's connections are counted alone.
        let client_fake = FakeHandshaker::default();
        let server_fake = FakeHandshaker::default();
        let client_hs = handshaker(&client_fake).await;
        let server = alts_server(handshaker(&server_fake).await).await;
        let alts = client_to(client_hs);
        // Each channel dials its own connection, so each runs a handshake.
        const CONNECTIONS: usize = 8;
        let channels: Vec<_> = (0..CONNECTIONS)
            .map(|_| alts_channel(server, alts.clone()))
            .collect();
        let calls = channels.iter().map(who);
        for seen in futures_util::future::join_all(calls).await {
            assert_eq!(seen.unwrap().auth, "Alts/PrivacyAndIntegrity");
        }
        // Later handshakes, once the first ones ended, use it too.
        let late = alts_channel(server, alts.clone());
        who(&late).await.unwrap();
        assert_eq!(client_fake.calls(), CONNECTIONS + 1);
        assert_eq!(server_fake.calls(), CONNECTIONS + 1);
        assert_eq!(client_fake.connections(), 1, "the client side's handshakes");
        assert_eq!(server_fake.connections(), 1, "the server side's handshakes");
    });
}

#[test]
fn each_runtime_on_a_thread_connects_to_the_handshaker_anew() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // A fake handshaker on a thread of its own, outliving the runtimes
    // below, counting the connections it accepts.
    let connections = Arc::new(AtomicUsize::new(0));
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    let counted = Arc::clone(&connections);
    std::thread::spawn(move || {
        rt::block_on(async move {
            let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
                .await
                .unwrap();
            addr_tx.send(listener.local_addr().unwrap()).unwrap();
            let gate = move |_: &grpc_compio::server::IncomingConnection| {
                counted.fetch_add(1, Ordering::SeqCst);
                grpc_compio::server::Admission::serve()
            };
            let router = Server::builder()
                .connection_gate(gate)
                .add_service(FakeHandshaker::default().service());
            router
                .serve_with_listener(listener, std::future::pending())
                .await
                .unwrap();
        })
    });
    let hs = addr_rx.recv().unwrap();

    // Two runtimes in turn on this thread, each with a few ALTS
    // connections. A channel from the first runtime would be dead in the
    // second (its tasks went with its runtime), and handshakes over it would
    // never finish; the second runtime connects anew, once.
    let run = || {
        rt::block_on(async {
            let server = alts_server(hs).await;
            for _ in 0..3 {
                let channel = alts_channel(server, client_to(hs));
                rt::timeout(Duration::from_secs(30), who(&channel))
                    .await
                    .expect("the handshake ends")
                    .unwrap();
            }
        });
        connections.load(Ordering::SeqCst)
    };
    let first = run();
    assert!((1..=2).contains(&first), "one per side at most: {first}");
    let second = run();
    assert_eq!(second, 2 * first, "the second runtime connects anew");
}
