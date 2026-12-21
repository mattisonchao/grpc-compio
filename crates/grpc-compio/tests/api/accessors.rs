//! Small public types and their accessors, conversions and texts: status
//! codes and statuses, connectivity states, requests and responses, and the
//! runtime's errors.

use std::error::Error as _;
use std::io;

use bytes::Bytes;
use grpc_compio::metadata::{AsciiMetadataValue, MetadataMap};
use grpc_compio::rt::{Elapsed, JoinError};
use grpc_compio::{
    Code, ConnectError, ConnectivityState, GrpcMethod, IntoRequest, IntoStreamingRequest, Request,
    Response, Status, rt,
};

/// Every code has the short description gRPC gives it.
#[test]
fn every_code_has_its_description() {
    let cases = [
        (Code::Ok, "success"),
        (Code::Cancelled, "operation cancelled"),
        (Code::Unknown, "unknown error"),
        (Code::InvalidArgument, "invalid argument"),
        (Code::DeadlineExceeded, "deadline exceeded"),
        (Code::NotFound, "requested entity not found"),
        (Code::AlreadyExists, "entity already exists"),
        (Code::PermissionDenied, "permission denied"),
        (Code::ResourceExhausted, "resource exhausted"),
        (Code::FailedPrecondition, "system not in the required state"),
        (Code::Aborted, "operation aborted"),
        (Code::OutOfRange, "out of the valid range"),
        (Code::Unimplemented, "not implemented or not supported"),
        (Code::Internal, "internal error"),
        (Code::Unavailable, "service unavailable"),
        (Code::DataLoss, "unrecoverable data loss"),
        (Code::Unauthenticated, "missing or invalid credentials"),
    ];
    for (code, description) in cases {
        assert_eq!(code.description(), description, "{code:?}");
    }
}

/// I/O errors map to the code closest to their kind.
#[test]
fn io_error_kinds_map_to_codes() {
    use io::ErrorKind as K;
    for (kind, code) in [
        (K::ConnectionAborted, Code::Aborted),
        (K::NotFound, Code::NotFound),
        (K::AlreadyExists, Code::AlreadyExists),
        (K::PermissionDenied, Code::PermissionDenied),
        (K::InvalidInput, Code::InvalidArgument),
    ] {
        assert_eq!(Status::from(io::Error::from(kind)).code(), code, "{kind:?}");
    }
}

/// `Debug` shows the message, details and metadata a status has.
#[test]
fn status_debug_shows_what_is_set() {
    let mut metadata = MetadataMap::new();
    metadata.insert("x-why", AsciiMetadataValue::from_static("because"));
    let status = Status::with_details_and_metadata(
        Code::Aborted,
        "conflict",
        Bytes::from_static(b"\x01"),
        metadata,
    );
    let debug = format!("{status:?}");
    for part in [
        "code: Aborted",
        "message: \"conflict\"",
        "details:",
        "metadata:",
    ] {
        assert!(debug.contains(part), "{part} in {debug}");
    }
}

/// A status without a message displays as its code alone.
#[test]
fn status_display_without_a_message() {
    assert_eq!(
        Status::new(Code::NotFound, "").to_string(),
        "status NotFound (requested entity not found)"
    );
}

/// A connect error is caused by the error it wraps.
#[test]
fn connect_error_source_is_the_wrapped_error() {
    let err = ConnectError(Box::new(io::Error::other("refused")));
    assert_eq!(err.to_string(), "refused");
    assert_eq!(err.source().unwrap().to_string(), "refused");
}

/// A request to the h2 test server: a POST with no body yet.
fn h2_request() -> http::Request<()> {
    http::Request::builder()
        .method("POST")
        .uri("http://test/svc/Method")
        .body(())
        .unwrap()
}

/// An h2 error with no reason (a misuse of the stream) is UNKNOWN, and a
/// GOAWAY with an error code from the peer is UNAVAILABLE.
#[test]
fn h2_errors_without_reason_and_goaway_map_to_codes() {
    rt::test(|| async {
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        // Takes one call, then ends the connection with GOAWAY
        // (PROTOCOL_ERROR). It hands its connection back rather than close
        // it: closing with unread bytes would reset the client's socket
        // before it reads the GOAWAY.
        let server = rt::spawn(async move {
            let (io, _) = listener.accept().await.unwrap();
            let mut conn = h2::server::handshake(io).await.unwrap();
            let call = conn.accept().await;
            conn.abrupt_shutdown(h2::Reason::PROTOCOL_ERROR);
            while let Some(Ok(_)) = conn.accept().await {}
            (conn, call)
        });

        let io = rt::TcpStream::connect(addr).await.unwrap();
        let (mut send, conn) = h2::client::handshake(io).await.unwrap();
        let conn = rt::spawn(conn);
        let (response, mut body) = send.send_request(h2_request(), false).unwrap();
        body.send_data(Bytes::from_static(b"x"), true).unwrap();
        // Sending after the end of the stream is a misuse h2 gives no reason for.
        let misuse = body.send_data(Bytes::new(), false).unwrap_err();
        assert_eq!(misuse.reason(), None);
        assert_eq!(Status::from(misuse).code(), Code::Unknown);

        let _ = response.await;
        drop((send, body));
        let goaway = conn.await.unwrap().unwrap_err();
        assert!(goaway.is_go_away(), "{goaway:?}");
        let status = Status::from(goaway);
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        drop(server.await.unwrap());
    });
}

/// Connectivity states print as gRPC names them.
#[test]
fn connectivity_states_display_their_names() {
    for (state, name) in [
        (ConnectivityState::Idle, "IDLE"),
        (ConnectivityState::Connecting, "CONNECTING"),
        (ConnectivityState::Ready, "READY"),
        (ConnectivityState::TransientFailure, "TRANSIENT_FAILURE"),
        (ConnectivityState::Shutdown, "SHUTDOWN"),
    ] {
        assert_eq!(state.to_string(), name);
    }
}

/// The method extension names its service and method.
#[test]
fn grpc_method_names_service_and_method() {
    let method = GrpcMethod::new("helloworld.Greeter", "SayHello");
    assert_eq!(method.service(), "helloworld.Greeter");
    assert_eq!(method.method(), "SayHello");
}

/// A request's message can be changed in place.
#[test]
fn request_get_mut_changes_the_message() {
    let mut request = Request::new(1);
    *request.get_mut() += 1;
    assert_eq!(*request.get_ref(), 2);
}

/// A message and a request both become a request, keeping the request's metadata.
#[test]
fn into_request_wraps_or_keeps() {
    assert_eq!(*7u8.into_request().get_ref(), 7);
    let mut request = Request::new(8);
    request
        .metadata_mut()
        .insert("x-id", AsciiMetadataValue::from_static("1"));
    let kept: Request<i32> = IntoRequest::<i32>::into_request(request);
    assert_eq!(kept.metadata().get("x-id").unwrap(), "1");
}

/// A stream and a request of a stream both become a streaming request.
#[test]
fn into_streaming_request_wraps_or_keeps() {
    let stream = futures_util::stream::iter([1, 2]);
    let wrapped = stream.into_streaming_request();
    let mut request = Request::new(futures_util::stream::iter([3]));
    request
        .metadata_mut()
        .insert("x-id", AsciiMetadataValue::from_static("2"));
    let kept = request.into_streaming_request();
    assert_eq!(kept.metadata().get("x-id").unwrap(), "2");
    assert!(wrapped.metadata().is_empty());
}

/// A response's extensions can be changed in place.
#[test]
fn response_extensions_mut() {
    let mut response = Response::new(());
    response.extensions_mut().insert(5u32);
    assert_eq!(response.extensions().get::<u32>(), Some(&5));
}

/// The runtime's errors say what happened.
#[test]
fn runtime_errors_display() {
    assert_eq!(JoinError::Cancelled.to_string(), "task was cancelled");
    assert_eq!(JoinError::Panicked.to_string(), "task panicked");
    assert_eq!(Elapsed.to_string(), "deadline has elapsed");
}

/// A core names its id, the size of its group and its CPU (none for a
/// group made by hand).
#[cfg(feature = "server")]
#[test]
fn a_core_debugs_its_id_and_count() {
    let cores: Vec<_> = grpc_compio::routing::Core::group(2).collect();
    let debug = format!("{:?}", cores[1]);
    assert!(debug.starts_with("Core { id: "), "{debug}");
    assert!(debug.ends_with("count: 2, cpu: None }"), "{debug}");
    assert_eq!(cores[1].cpu(), None);
}
