//! The handshake driver against the fake handshaker service, served by a
//! real grpc-compio server, on compio and on compio-sim.

use std::future::Future;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use bytes::Bytes;
use grpc_compio::rt;
use grpc_compio::server::Listener;
use grpc_compio::server::ListenerOptions;
use grpc_compio::server::Server;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::DuplexStream;

use super::*;
use crate::fake_handshaker::DEFAULT_CLIENT_ACCOUNT;
use crate::fake_handshaker::DEFAULT_SERVER_ACCOUNT;
use crate::fake_handshaker::FakeHandshaker;
use crate::fake_handshaker::Faults;
use crate::fake_handshaker::frame;
use crate::handshake::HandshakeResult;

/// Serves `fake` on an in-process listener and returns a channel to it.
fn serve(fake: &FakeHandshaker) -> Channel {
    let (listener, endpoint) = Listener::in_process();
    let router = Server::builder().add_service(fake.service());
    rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();
    endpoint.connect_lazy()
}

fn account(identity: &pb::Identity) -> Option<&str> {
    crate::handshake::service_account(identity)
}

/// Runs a client and a server handshake against each other over an
/// in-memory pipe, each with its own channel to `fake`.
async fn handshake_pair(
    fake: &FakeHandshaker,
    client: ClientOptions,
    server: ServerOptions,
) -> (
    Result<(HandshakeResult, DuplexStream), HandshakeError>,
    Result<(HandshakeResult, DuplexStream), HandshakeError>,
) {
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let server_channel = serve(fake);
    let server_side =
        rt::spawn(async move { server_handshake(server_channel, server_io, &server).await });
    let client_result = client_handshake(serve(fake), client_io, &client).await;
    let server_result = server_side.await.expect("server handshake task");
    (client_result, server_result)
}

#[test]
fn client_and_server_agree_on_key_and_identities() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let client = ClientOptions {
            target_service_accounts: vec![DEFAULT_SERVER_ACCOUNT.to_owned()],
            ..ClientOptions::default()
        };
        let (client, server) = handshake_pair(&fake, client, ServerOptions::default()).await;
        let (client, mut client_io) = client.expect("client handshake");
        let (server, mut server_io) = server.expect("server handshake");

        assert_eq!(client.key_data, server.key_data);
        assert_eq!(client.key_data.len(), 44);
        assert_eq!(account(&client.peer_identity), Some(DEFAULT_SERVER_ACCOUNT));
        assert_eq!(
            account(&client.local_identity),
            Some(DEFAULT_CLIENT_ACCOUNT)
        );
        assert_eq!(account(&server.peer_identity), Some(DEFAULT_CLIENT_ACCOUNT));
        assert_eq!(
            account(&server.local_identity),
            Some(DEFAULT_SERVER_ACCOUNT)
        );
        assert_eq!(client.record_protocol, "ALTSRP_GCM_AES128_REKEY");
        assert_eq!(client.application_protocol, "grpc");
        assert_eq!(client.max_frame_size, Some(64 * 1024));
        assert_eq!(
            server.peer_attributes.get("fake").map(String::as_str),
            Some("yes")
        );
        assert!(client.leftover.is_empty());
        assert!(server.leftover.is_empty());
        assert_eq!(fake.calls(), 2);

        // The streams come back usable, positioned after the handshake.
        client_io.write_all(b"after").await.unwrap();
        let mut buf = [0; 5];
        server_io.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"after");
    });
}

#[test]
fn configured_identities_reach_the_service() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let client = ClientOptions {
            local_service_account: Some("alice@x".to_owned()),
            target_service_accounts: vec!["bob@x".to_owned()],
            target_name: "bob.internal:443".to_owned(),
            ..ClientOptions::default()
        };
        let server = ServerOptions {
            local_service_accounts: vec!["bob@x".to_owned()],
            ..ServerOptions::default()
        };
        let (client, server) = handshake_pair(&fake, client, server).await;
        let (client, _) = client.expect("client handshake");
        let (server, _) = server.expect("server handshake");
        assert_eq!(account(&client.peer_identity), Some("bob@x"));
        assert_eq!(account(&server.peer_identity), Some("alice@x"));
        let starts = fake
            .requests()
            .into_iter()
            .filter_map(|request| match request.req_oneof {
                Some(pb::handshaker_req::ReqOneof::ClientStart(start)) => Some(start),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].target_name, "bob.internal:443");
    });
}

/// Reads exactly `len` bytes from `io`.
async fn read_n(io: &mut DuplexStream, len: usize) -> Vec<u8> {
    let mut buf = vec![0; len];
    io.read_exact(&mut buf).await.unwrap();
    buf
}

#[test]
fn server_hands_back_bytes_sent_after_the_handshake() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let (mut peer, server_io) = tokio::io::duplex(64 * 1024);
        let channel = serve(&fake);
        let server = rt::spawn(async move {
            server_handshake(channel, server_io, &ServerOptions::default()).await
        });
        // A scripted client: HELLO split across two writes, then FINISH
        // together with the first record bytes.
        let hello = frame(1, b"\0\0\0\0\0\0\0\x01carol@x");
        peer.write_all(&hello[..4]).await.unwrap();
        peer.flush().await.unwrap();
        rt::sleep(std::time::Duration::from_millis(10)).await;
        peer.write_all(&hello[4..]).await.unwrap();
        let reply_len = 3 + 8 + DEFAULT_SERVER_ACCOUNT.len();
        let reply = read_n(&mut peer, reply_len).await;
        assert_eq!(reply[0], 2);
        peer.write_all(&[frame(3, b""), b"record".to_vec()].concat())
            .await
            .unwrap();
        let (result, _) = server.await.unwrap().expect("server handshake");
        assert_eq!(result.leftover, Bytes::from_static(b"record"));
        assert_eq!(account(&result.peer_identity), Some("carol@x"));
    });
}

#[test]
fn client_waits_for_a_whole_reply() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let (client_io, mut peer) = tokio::io::duplex(64 * 1024);
        let channel = serve(&fake);
        let client = rt::spawn(async move {
            client_handshake(channel, client_io, &ClientOptions::default()).await
        });
        let hello_len = 3 + 8 + DEFAULT_CLIENT_ACCOUNT.len();
        read_n(&mut peer, hello_len).await;
        let reply = frame(2, b"\0\0\0\0\0\0\0\x02dave@x");
        peer.write_all(&reply[..5]).await.unwrap();
        rt::sleep(std::time::Duration::from_millis(10)).await;
        peer.write_all(&reply[5..]).await.unwrap();
        assert_eq!(read_n(&mut peer, 3).await, frame(3, b""));
        let (result, _) = client.await.unwrap().expect("client handshake");
        assert_eq!(account(&result.peer_identity), Some("dave@x"));
    });
}

/// Runs a client against a real server handshake with `faults` and returns
/// the client's error.
async fn client_error(faults: Faults, client: ClientOptions) -> HandshakeError {
    let fake = FakeHandshaker::with_faults(faults);
    let (client, _server) = handshake_pair(&fake, client, ServerOptions::default()).await;
    client.expect_err("client handshake should fail")
}

#[test]
fn service_status_fails_the_handshake() {
    rt::test(|| async {
        let faults = Faults {
            status_at: Some((0, 14, "busy".to_owned())),
            ..Faults::default()
        };
        let error = client_error(faults, ClientOptions::default()).await;
        assert!(
            matches!(&error, HandshakeError::Service { code: 14, details } if details == "busy"),
            "{error:?}"
        );
    });
}

#[test]
fn service_rpc_error_fails_the_handshake() {
    rt::test(|| async {
        let faults = Faults {
            rpc_error_at: Some(1),
            ..Faults::default()
        };
        let error = client_error(faults, ClientOptions::default()).await;
        assert!(
            matches!(&error, HandshakeError::Rpc(status) if status.code() == grpc_compio::Code::Unavailable),
            "{error:?}"
        );
    });
}

#[test]
fn service_closing_early_fails_the_handshake() {
    rt::test(|| async {
        for step in [0, 1] {
            let faults = Faults {
                close_at: Some(step),
                ..Faults::default()
            };
            let error = client_error(faults, ClientOptions::default()).await;
            assert!(
                matches!(error, HandshakeError::ServiceClosed),
                "step {step}: {error:?}"
            );
        }
    });
}

#[test]
fn response_without_status_fails_the_handshake() {
    rt::test(|| async {
        let faults = Faults {
            omit_status: true,
            ..Faults::default()
        };
        let error = client_error(faults, ClientOptions::default()).await;
        assert!(matches!(error, HandshakeError::MissingStatus), "{error:?}");
    });
}

#[test]
fn bad_peer_rpc_versions_fail_the_handshake() {
    rt::test(|| async {
        let faults = Faults {
            peer_rpc_versions: Some((3, 0, 3, 0)),
            ..Faults::default()
        };
        let error = client_error(faults, ClientOptions::default()).await;
        assert!(
            matches!(error, HandshakeError::IncompatibleRpcVersions),
            "{error:?}"
        );
    });
}

#[test]
fn mismatched_peer_identity_fails_the_handshake() {
    rt::test(|| async {
        let targets = ClientOptions {
            target_service_accounts: vec![DEFAULT_SERVER_ACCOUNT.to_owned()],
            ..ClientOptions::default()
        };
        // The service vouches for someone else; the client's own check
        // refuses it.
        let faults = Faults {
            peer_account: Some("mallory@x".to_owned()),
            ignore_targets: true,
            ..Faults::default()
        };
        let error = client_error(faults, targets.clone()).await;
        assert!(
            matches!(&error, HandshakeError::TargetMismatch { peer } if peer == "mallory@x"),
            "{error:?}"
        );
        // A service that checks targets refuses it itself.
        let other = ClientOptions {
            target_service_accounts: vec!["someone-else@x".to_owned()],
            ..ClientOptions::default()
        };
        let error = client_error(Faults::default(), other).await;
        assert!(
            matches!(error, HandshakeError::Service { code: 7, .. }),
            "{error:?}"
        );
    });
}

#[test]
fn unreachable_service_fails_the_handshake() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        drop(listener);
        let (client_io, _peer) = tokio::io::duplex(1024);
        let error = client_handshake(
            endpoint.connect_lazy(),
            client_io,
            &ClientOptions::default(),
        )
        .await
        .expect_err("no service");
        assert!(matches!(error, HandshakeError::Rpc(_)), "{error:?}");
    });
}

#[test]
fn peer_closing_fails_the_handshake() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        // The client closes before saying anything.
        let (server_io, peer) = tokio::io::duplex(1024);
        drop(peer);
        let error = server_handshake(serve(&fake), server_io, &ServerOptions::default())
            .await
            .expect_err("peer closed");
        assert!(matches!(error, HandshakeError::PeerClosed), "{error:?}");

        // The server closes after the client's first message.
        let (client_io, mut peer) = tokio::io::duplex(1024);
        let channel = serve(&fake);
        let client = rt::spawn(async move {
            client_handshake(channel, client_io, &ClientOptions::default()).await
        });
        read_n(&mut peer, 3 + 8 + DEFAULT_CLIENT_ACCOUNT.len()).await;
        drop(peer);
        let error = client.await.unwrap().expect_err("peer closed");
        assert!(matches!(error, HandshakeError::PeerClosed), "{error:?}");
    });
}

#[test]
fn peer_write_failure_fails_the_handshake() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let (client_io, peer) = tokio::io::duplex(1024);
        drop(peer);
        let error = client_handshake(serve(&fake), client_io, &ClientOptions::default())
            .await
            .expect_err("peer gone");
        assert!(matches!(error, HandshakeError::Io(_)), "{error:?}");
    });
}

#[test]
fn handshakes_over_tcp() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let router = Server::builder().add_service(fake.service());
        rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();
        let endpoint =
            grpc_compio::client::Endpoint::from_shared(format!("http://{addr}")).unwrap();

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let server_channel = endpoint.connect_lazy();
        let server = rt::spawn(async move {
            server_handshake(server_channel, server_io, &ServerOptions::default()).await
        });
        let (client, _) = client_handshake(
            endpoint.connect_lazy(),
            client_io,
            &ClientOptions::default(),
        )
        .await
        .expect("client handshake");
        let (server, _) = server.await.unwrap().expect("server handshake");
        assert_eq!(client.key_data, server.key_data);
    });
}

#[test]
fn concurrent_handshakes_are_limited_per_slot() {
    rt::test(|| async {
        let fake = FakeHandshaker::default();
        let client = ClientOptions {
            max_concurrent_handshakes: 1,
            ..ClientOptions::default()
        };
        let server = ServerOptions {
            max_concurrent_handshakes: 1,
            ..ServerOptions::default()
        };
        let pairs = (0..3)
            .map(|_| {
                let fake = fake.clone();
                let (client, server) = (client.clone(), server.clone());
                rt::spawn(async move { handshake_pair(&fake, client, server).await })
            })
            .collect::<Vec<_>>();
        for pair in pairs {
            let (client, server) = pair.await.unwrap();
            client.expect("client handshake");
            server.expect("server handshake");
        }
        assert_eq!(fake.calls(), 6);
        // One client call and one server call at a time.
        assert!(fake.max_active() <= 2, "{}", fake.max_active());
    });
}

/// Polls `future` once.
fn poll_once<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn slots_go_to_waiters_in_order_and_survive_cancellation() {
    rt::test(|| async {
        let first = Permit::acquire(Role::Client, 1).await;
        let mut second = Box::pin(Permit::acquire(Role::Client, 1));
        let mut third = Box::pin(Permit::acquire(Role::Client, 1));
        assert!(poll_once(second.as_mut()).is_pending());
        assert!(poll_once(third.as_mut()).is_pending());

        // The slot goes to `second`, which is cancelled before it sees it:
        // the slot moves on to `third`.
        drop(first);
        drop(second);
        let third = match poll_once(third.as_mut()) {
            Poll::Ready(permit) => permit,
            Poll::Pending => panic!("third should have the slot"),
        };

        // A waiter that gives up before any slot frees is skipped.
        let mut fourth = Box::pin(Permit::acquire(Role::Client, 1));
        assert!(poll_once(fourth.as_mut()).is_pending());
        drop(fourth);
        drop(third);

        // The slot is free again; the server side has its own.
        let again = Permit::acquire(Role::Client, 1).await;
        let server = Permit::acquire(Role::Server, 1).await;
        drop((again, server));
        CLIENT_LIMITER.with(|limiter| assert_eq!(limiter.running.get(), 0));
        SERVER_LIMITER.with(|limiter| assert_eq!(limiter.running.get(), 0));
    });
}

/// Both sides of a handshake against gRPC C++'s fake handshaker server
/// (its test tree's `fake_handshaker_server`), at the address in
/// `ALTS_INTEROP_HANDSHAKER` (`http://[::1]:55056` by default). Run by
/// `scripts/interop/alts.sh check`, which starts that server.
// Off compio-sim: it talks to a real server outside the simulation.
#[cfg(not(compio_sim))]
#[test]
#[ignore = "needs gRPC C++'s fake handshaker server: scripts/interop/alts.sh check"]
fn cpp_fake_handshaker_interop() {
    rt::test(|| async {
        let address = std::env::var("ALTS_INTEROP_HANDSHAKER")
            .unwrap_or_else(|_| "http://[::1]:55056".to_owned());
        let peer = std::env::var("ALTS_INTEROP_PEER_IDENTITY")
            .unwrap_or_else(|_| "peer_identity".to_owned());
        let endpoint = grpc_compio::client::Endpoint::from_shared(address).unwrap();
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let server_channel = endpoint.connect_lazy();
        let server = rt::spawn(async move {
            server_handshake(server_channel, server_io, &ServerOptions::default()).await
        });
        let (client, mut client_io) = client_handshake(
            endpoint.connect_lazy(),
            client_io,
            &ClientOptions::default(),
        )
        .await
        .expect("client handshake against the C++ fake handshaker");
        let (server, mut server_io) = server
            .await
            .unwrap()
            .expect("server handshake against the C++ fake handshaker");
        for result in [&client, &server] {
            assert_eq!(result.record_protocol, "ALTSRP_GCM_AES128_REKEY");
            assert_eq!(result.application_protocol, "grpc");
            assert_eq!(account(&result.peer_identity), Some(peer.as_str()));
            assert_eq!(account(&result.local_identity), Some("local_identity"));
            assert_eq!(result.key_data, vec![0; 1024]);
            assert_eq!(result.max_frame_size, Some(16 * 1024));
            assert_eq!(
                result.peer_rpc_versions,
                crate::handshake::local_rpc_versions()
            );
            assert!(result.leftover.is_empty());
        }
        client_io.write_all(b"after").await.unwrap();
        let mut buf = [0; 5];
        server_io.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"after");
        println!("ALTS handshake against gRPC C++'s fake handshaker server: ok");
    });
}
