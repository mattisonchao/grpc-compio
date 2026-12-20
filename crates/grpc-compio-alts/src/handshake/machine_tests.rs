use std::collections::HashMap;

use bytes::Bytes;

use super::*;
use crate::handshake::options::MAX_FRAME_SIZE;
use crate::handshake::options::MIN_FRAME_SIZE;
use crate::handshake::result;
use crate::pb::rpc_protocol_versions::Version;

fn account(name: &str) -> pb::Identity {
    service_account_identity(name)
}

fn versions(max: (u32, u32), min: (u32, u32)) -> pb::RpcProtocolVersions {
    pb::RpcProtocolVersions {
        max_rpc_version: Some(Version {
            major: max.0,
            minor: max.1,
        }),
        min_rpc_version: Some(Version {
            major: min.0,
            minor: min.1,
        }),
    }
}

fn service_result(peer: &str) -> pb::HandshakerResult {
    let mut peer_identity = account(peer);
    peer_identity
        .attributes
        .insert("zone".to_owned(), "a".to_owned());
    pb::HandshakerResult {
        application_protocol: "grpc".to_owned(),
        record_protocol: "ALTSRP_GCM_AES128_REKEY".to_owned(),
        key_data: vec![7; 44],
        peer_identity: Some(peer_identity),
        local_identity: Some(account("me@x")),
        keep_channel_open: false,
        peer_rpc_versions: Some(versions((2, 1), (2, 1))),
        max_frame_size: 64 * 1024,
        transport_protocol: None,
    }
}

fn ok(out: &[u8], consumed: u32, result: Option<pb::HandshakerResult>) -> pb::HandshakerResp {
    pb::HandshakerResp {
        out_frames: out.to_vec(),
        bytes_consumed: consumed,
        result,
        status: Some(pb::HandshakerStatus {
            code: 0,
            details: String::new(),
        }),
    }
}

fn next_req(bytes: &[u8]) -> pb::HandshakerReq {
    pb::HandshakerReq {
        req_oneof: Some(ReqOneof::Next(pb::NextHandshakeMessageReq {
            in_bytes: bytes.to_vec(),
            network_latency_ms: 0,
        })),
    }
}

fn client_options() -> ClientOptions {
    ClientOptions {
        target_name: "backend:443".to_owned(),
        target_service_accounts: vec!["other@x".to_owned(), "peer@x".to_owned()],
        local_service_account: Some("me@x".to_owned()),
        ..ClientOptions::default()
    }
}

fn done(action: Action) -> HandshakeResult {
    match action {
        Action::Done(result) => *result,
        other => panic!("expected Done, got {other:?}"),
    }
}

/// A client past its start request, waiting for the service.
fn started_client(options: &ClientOptions) -> Handshake {
    let mut handshake = Handshake::client(options);
    assert!(matches!(handshake.start(), Ok(Action::SendToService(_))));
    handshake
}

/// A client that has sent peer bytes `input` to the service.
fn client_after_peer_bytes(options: &ClientOptions, input: &'static [u8]) -> Handshake {
    let mut handshake = started_client(options);
    handshake
        .handle_response(ok(b"", 0, None))
        .expect("first response");
    handshake
        .handle_peer_bytes(Bytes::from_static(input))
        .expect("peer bytes");
    handshake
}

#[test]
fn client_exchange_sends_exact_messages() {
    let options = client_options();
    let mut handshake = Handshake::client(&options);

    let start = pb::HandshakerReq {
        req_oneof: Some(ReqOneof::ClientStart(pb::StartClientHandshakeReq {
            handshake_security_protocol: pb::HandshakeProtocol::Alts.into(),
            application_protocols: vec!["grpc".to_owned()],
            record_protocols: vec![
                "ALTSRP_GCM_AES128_REKEY".to_owned(),
                "ALTSRP_GCM_AES128".to_owned(),
            ],
            target_identities: vec![account("other@x"), account("peer@x")],
            local_identity: Some(account("me@x")),
            target_name: "backend:443".to_owned(),
            rpc_versions: Some(versions((2, 1), (2, 1))),
            max_frame_size: 1024 * 1024,
            ..pb::StartClientHandshakeReq::default()
        })),
    };
    assert_eq!(
        handshake.start().unwrap(),
        Action::SendToService(Box::new(start))
    );
    assert_eq!(
        handshake.handle_response(ok(b"hello", 0, None)).unwrap(),
        Action::SendToPeer(Bytes::from_static(b"hello"))
    );
    assert_eq!(handshake.handle_peer_written().unwrap(), Action::ReadPeer);
    assert_eq!(
        handshake
            .handle_peer_bytes(Bytes::from_static(b"reply"))
            .unwrap(),
        Action::SendToService(Box::new(next_req(b"reply")))
    );
    assert_eq!(
        handshake
            .handle_response(ok(b"finish", 5, Some(service_result("peer@x"))))
            .unwrap(),
        Action::SendToPeer(Bytes::from_static(b"finish"))
    );
    let result = done(handshake.handle_peer_written().unwrap());

    assert_eq!(result.record_protocol, "ALTSRP_GCM_AES128_REKEY");
    assert_eq!(result.key_data, vec![7; 44]);
    assert_eq!(result.application_protocol, "grpc");
    assert_eq!(
        result::service_account(&result.peer_identity),
        Some("peer@x")
    );
    assert_eq!(
        result::service_account(&result.local_identity),
        Some("me@x")
    );
    assert_eq!(result.peer_rpc_versions, versions((2, 1), (2, 1)));
    assert_eq!(result.max_frame_size, Some(64 * 1024));
    assert_eq!(result.frame_size(), 64 * 1024);
    assert!(result.leftover.is_empty());
    assert_eq!(
        result.peer_attributes,
        HashMap::from([("zone".to_owned(), "a".to_owned())])
    );
    // Finished: nothing more is taken.
    assert!(matches!(
        handshake.handle_peer_written(),
        Err(HandshakeError::WrongState("a peer write"))
    ));
}

#[test]
fn server_exchange_sends_exact_messages() {
    let options = ServerOptions {
        local_service_accounts: vec!["server@x".to_owned()],
        max_frame_size: 32 * 1024,
        ..ServerOptions::default()
    };
    let mut handshake = Handshake::server(&options);
    assert_eq!(handshake.start().unwrap(), Action::ReadPeer);

    let parameters = pb::ServerHandshakeParameters {
        record_protocols: vec![
            "ALTSRP_GCM_AES128_REKEY".to_owned(),
            "ALTSRP_GCM_AES128".to_owned(),
        ],
        local_identities: vec![account("server@x")],
        token: None,
    };
    let start = pb::HandshakerReq {
        req_oneof: Some(ReqOneof::ServerStart(pb::StartServerHandshakeReq {
            application_protocols: vec!["grpc".to_owned()],
            handshake_parameters: HashMap::from([(2, parameters)]),
            in_bytes: b"hello".to_vec(),
            rpc_versions: Some(versions((2, 1), (2, 1))),
            max_frame_size: 32 * 1024,
            ..pb::StartServerHandshakeReq::default()
        })),
    };
    assert_eq!(
        handshake
            .handle_peer_bytes(Bytes::from_static(b"hello"))
            .unwrap(),
        Action::SendToService(Box::new(start))
    );
    assert_eq!(
        handshake.handle_response(ok(b"reply", 5, None)).unwrap(),
        Action::SendToPeer(Bytes::from_static(b"reply"))
    );
    assert_eq!(handshake.handle_peer_written().unwrap(), Action::ReadPeer);
    // The client's last handshake message and its first HTTP/2 bytes
    // arrive together.
    assert_eq!(
        handshake
            .handle_peer_bytes(Bytes::from_static(b"finishPRI *"))
            .unwrap(),
        Action::SendToService(Box::new(next_req(b"finishPRI *")))
    );
    let result = done(
        handshake
            .handle_response(ok(b"", 6, Some(service_result("client@x"))))
            .unwrap(),
    );
    assert_eq!(result.leftover, Bytes::from_static(b"PRI *"));
    // The smaller of the two sides' limits.
    assert_eq!(result.max_frame_size, Some(32 * 1024));
}

#[test]
fn server_result_on_start_keeps_unconsumed_start_bytes() {
    let mut handshake = Handshake::server(&ServerOptions::default());
    handshake.start().unwrap();
    handshake
        .handle_peer_bytes(Bytes::from_static(b"allinonedata"))
        .unwrap();
    let result = done(
        handshake
            .handle_response(ok(b"", 8, Some(service_result("client@x"))))
            .unwrap(),
    );
    assert_eq!(result.leftover, Bytes::from_static(b"data"));
}

#[test]
fn response_without_frames_or_result_reads_more() {
    let mut handshake = Handshake::server(&ServerOptions::default());
    handshake.start().unwrap();
    handshake
        .handle_peer_bytes(Bytes::from_static(b"hel"))
        .unwrap();
    assert_eq!(
        handshake.handle_response(ok(b"", 3, None)).unwrap(),
        Action::ReadPeer
    );
    assert_eq!(
        handshake
            .handle_peer_bytes(Bytes::from_static(b"lo"))
            .unwrap(),
        Action::SendToService(Box::new(next_req(b"lo")))
    );
}

#[test]
fn over_consumed_leaves_no_leftover() {
    let mut handshake = client_after_peer_bytes(&ClientOptions::default(), b"ab");
    let result = done(
        handshake
            .handle_response(ok(b"", 10, Some(service_result("peer@x"))))
            .unwrap(),
    );
    assert!(result.leftover.is_empty());
}

#[test]
fn service_status_fails_without_sending() {
    let mut handshake = started_client(&ClientOptions::default());
    let response = pb::HandshakerResp {
        out_frames: b"ignored".to_vec(),
        status: Some(pb::HandshakerStatus {
            code: 7,
            details: "denied".to_owned(),
        }),
        ..pb::HandshakerResp::default()
    };
    let error = handshake.handle_response(response).unwrap_err();
    assert!(
        matches!(&error, HandshakeError::Service { code: 7, details } if details == "denied"),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "status 7 from handshaker service: denied"
    );
    // A failed handshake takes no more events.
    assert!(matches!(
        handshake.handle_response(ok(b"", 0, None)),
        Err(HandshakeError::WrongState("a service response"))
    ));
}

#[test]
fn response_without_status_fails() {
    let mut handshake = started_client(&ClientOptions::default());
    let response = pb::HandshakerResp {
        status: None,
        ..ok(b"x", 0, None)
    };
    assert!(matches!(
        handshake.handle_response(response),
        Err(HandshakeError::MissingStatus)
    ));
}

/// Runs a client to a final response carrying `result` and returns the
/// error it fails with.
fn client_fails_with(options: &ClientOptions, result: pb::HandshakerResult) -> HandshakeError {
    let mut handshake = started_client(options);
    handshake
        .handle_response(ok(b"x", 0, Some(result)))
        .unwrap_err()
}

type Spoil = Box<dyn Fn(&mut pb::HandshakerResult)>;

#[test]
fn result_checks_reject_unusable_results() {
    let options = ClientOptions::default();
    let cases: Vec<(&str, Spoil)> = vec![
        ("no peer identity", Box::new(|r| r.peer_identity = None)),
        (
            "no peer service account",
            Box::new(|r| {
                r.peer_identity = Some(pb::Identity {
                    identity_oneof: Some(IdentityOneof::Hostname("host".to_owned())),
                    attributes: HashMap::new(),
                });
            }),
        ),
        (
            "no peer service account",
            Box::new(|r| r.peer_identity = Some(account(""))),
        ),
        ("key data too short", Box::new(|r| r.key_data = vec![1; 43])),
        (
            "no peer RPC versions",
            Box::new(|r| r.peer_rpc_versions = None),
        ),
        (
            "no application protocol",
            Box::new(|r| r.application_protocol.clear()),
        ),
        (
            "no record protocol",
            Box::new(|r| r.record_protocol.clear()),
        ),
        ("no local identity", Box::new(|r| r.local_identity = None)),
    ];
    for (want, spoil) in cases {
        let mut result = service_result("peer@x");
        spoil(&mut result);
        let error = client_fails_with(&options, result);
        assert!(
            matches!(error, HandshakeError::InvalidResult(why) if why == want),
            "{want}: {error:?}"
        );
    }
    let error = client_fails_with(&options, {
        let mut result = service_result("peer@x");
        result.key_data.clear();
        result
    });
    assert_eq!(
        error.to_string(),
        "invalid handshake result: key data too short"
    );
}

#[test]
fn local_identity_without_account_is_accepted() {
    let mut result = service_result("peer@x");
    result.local_identity = Some(pb::Identity::default());
    let mut handshake = started_client(&ClientOptions::default());
    let result = done(handshake.handle_response(ok(b"", 0, Some(result))).unwrap());
    assert_eq!(result.local_identity, pb::Identity::default());
}

#[test]
fn rpc_versions_must_overlap() {
    let cases = [
        ((2, 1), (2, 1), true),
        ((3, 0), (2, 0), true),
        ((2, 5), (2, 1), true),
        ((3, 0), (3, 0), false),
        ((2, 0), (1, 0), false),
        ((2, 2), (2, 2), false),
    ];
    for (max, min, compatible) in cases {
        assert_eq!(
            result::rpc_versions_compatible(&versions(max, min)),
            compatible,
            "{max:?}..{min:?}"
        );
        let mut result = service_result("peer@x");
        result.peer_rpc_versions = Some(versions(max, min));
        let mut handshake = started_client(&ClientOptions::default());
        let outcome = handshake.handle_response(ok(b"", 0, Some(result)));
        if compatible {
            assert!(matches!(outcome, Ok(Action::Done(_))), "{max:?}..{min:?}");
        } else {
            assert!(
                matches!(outcome, Err(HandshakeError::IncompatibleRpcVersions)),
                "{max:?}..{min:?}"
            );
        }
    }
    // A peer that names no versions supports none.
    assert!(!result::rpc_versions_compatible(
        &pb::RpcProtocolVersions::default()
    ));
}

#[test]
fn client_checks_peer_against_targets() {
    let error = client_fails_with(&client_options(), service_result("stranger@x"));
    assert!(
        matches!(&error, HandshakeError::TargetMismatch { peer } if peer == "stranger@x"),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "peer identity \"stranger@x\" is not one of the target identities"
    );
    // No targets: any peer.
    let mut handshake = started_client(&ClientOptions::default());
    assert!(matches!(
        handshake.handle_response(ok(b"", 0, Some(service_result("stranger@x")))),
        Ok(Action::Done(_))
    ));
}

#[test]
fn frame_size_is_negotiated_within_limits() {
    let cases = [
        // (peer, local, negotiated)
        (0, MAX_FRAME_SIZE, None),
        (8 * 1024, MAX_FRAME_SIZE, Some(MIN_FRAME_SIZE)),
        (64 * 1024, MAX_FRAME_SIZE, Some(64 * 1024)),
        (4 * 1024 * 1024, MAX_FRAME_SIZE, Some(MAX_FRAME_SIZE)),
        (64 * 1024, 32 * 1024, Some(32 * 1024)),
        (64 * 1024, 1024, Some(MIN_FRAME_SIZE)),
    ];
    for (peer, local, want) in cases {
        let options = ClientOptions {
            max_frame_size: local,
            ..ClientOptions::default()
        };
        let mut result = service_result("peer@x");
        result.max_frame_size = peer;
        let mut handshake = started_client(&options);
        let result = done(handshake.handle_response(ok(b"", 0, Some(result))).unwrap());
        assert_eq!(result.max_frame_size, want, "peer {peer}, local {local}");
        assert_eq!(result.frame_size(), want.unwrap_or(MIN_FRAME_SIZE));
    }
}

#[test]
fn oversized_local_frame_limit_is_sent_as_u32_max() {
    let options = ClientOptions {
        max_frame_size: usize::MAX,
        ..ClientOptions::default()
    };
    let mut handshake = Handshake::client(&options);
    let Action::SendToService(request) = handshake.start().unwrap() else {
        panic!("expected a request");
    };
    let Some(ReqOneof::ClientStart(start)) = request.req_oneof else {
        panic!("expected a client start");
    };
    assert_eq!(start.max_frame_size, u32::MAX);
}

#[test]
fn events_in_the_wrong_state_fail() {
    let mut handshake = started_client(&ClientOptions::default());
    assert!(matches!(
        handshake.start(),
        Err(HandshakeError::WrongState("start"))
    ));

    let mut handshake = started_client(&ClientOptions::default());
    assert!(matches!(
        handshake.handle_peer_bytes(Bytes::from_static(b"x")),
        Err(HandshakeError::WrongState("peer bytes"))
    ));

    let mut handshake = Handshake::server(&ServerOptions::default());
    assert!(matches!(
        handshake.handle_response(ok(b"", 0, None)),
        Err(HandshakeError::WrongState("a service response"))
    ));

    let mut handshake = Handshake::server(&ServerOptions::default());
    let error = handshake.handle_peer_written().unwrap_err();
    assert_eq!(
        error.to_string(),
        "ALTS handshake got a peer write in the wrong state"
    );
}

#[test]
fn closed_peer_or_service_fails() {
    let mut handshake = Handshake::server(&ServerOptions::default());
    handshake.start().unwrap();
    let error = handshake.handle_peer_closed();
    assert!(matches!(error, HandshakeError::PeerClosed));
    assert_eq!(
        error.to_string(),
        "peer closed the connection during the ALTS handshake"
    );
    assert!(matches!(
        handshake.handle_peer_bytes(Bytes::from_static(b"x")),
        Err(HandshakeError::WrongState(_))
    ));

    let mut handshake = started_client(&ClientOptions::default());
    let error = handshake.handle_service_closed();
    assert!(matches!(error, HandshakeError::ServiceClosed));
    assert_eq!(
        error.to_string(),
        "handshaker service closed the call before the handshake finished"
    );
}

#[test]
fn other_errors_display() {
    let rpc = HandshakeError::Rpc(grpc_compio::Status::unavailable("down"));
    assert!(
        rpc.to_string()
            .starts_with("handshaker service call failed: ")
    );
    assert_eq!(
        HandshakeError::MissingStatus.to_string(),
        "handshaker service response has no status"
    );
    assert_eq!(
        HandshakeError::IncompatibleRpcVersions.to_string(),
        "peer RPC protocol versions are incompatible with ours"
    );
    let io = HandshakeError::from(std::io::Error::other("boom"));
    assert_eq!(io.to_string(), "ALTS handshake I/O failed: boom");
}

#[test]
fn result_debug_hides_key_data() {
    let mut handshake = started_client(&ClientOptions::default());
    let result = done(
        handshake
            .handle_response(ok(b"", 0, Some(service_result("peer@x"))))
            .unwrap(),
    );
    let debug = format!("{result:?}");
    assert!(debug.contains("key_data: <44 bytes>"), "{debug}");
    assert!(!debug.contains("[7, 7"), "{debug}");
}

#[test]
fn defaults_follow_grpc_cpp() {
    let client = ClientOptions::default();
    assert_eq!(
        client.record_protocols,
        ["ALTSRP_GCM_AES128_REKEY", "ALTSRP_GCM_AES128"]
    );
    assert_eq!(client.max_frame_size, 1024 * 1024);
    assert_eq!(client.max_concurrent_handshakes, 100);
    assert!(client.target_service_accounts.is_empty());
    assert!(client.local_service_account.is_none());
    let server = ServerOptions::default();
    assert_eq!(server.record_protocols, client.record_protocols);
    assert_eq!(server.max_frame_size, 1024 * 1024);
    assert_eq!(server.max_concurrent_handshakes, 100);
    assert!(server.local_service_accounts.is_empty());
}
