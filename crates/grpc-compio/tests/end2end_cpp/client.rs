//! gRPC C++'s core end-to-end scenarios, the client's side: grpc-compio's
//! client against a scripted server. Each test names the C++ file it comes
//! from, under grpc/test/core/end2end/tests. Runs on compio and under the
//! deterministic runtime.

use crate::common;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(bytes = "bytes", tag = "1")]
    data: Bytes,
}

type Codec = ProstCodec<Blob, Blob>;

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

fn blob(data: Bytes) -> Request<Blob> {
    Request::new(Blob { data })
}

/// A unary call to `method` with `request`.
async fn unary(client: &Client<Channel>, method: &str, request: Request<Blob>) -> Status {
    match client.unary(request, &path(method), Codec::default()).await {
        Ok(_) => Status::ok(""),
        Err(status) => status,
    }
}

fn timed(timeout: Duration) -> Request<Blob> {
    let mut request = blob(Bytes::new());
    request.set_timeout(timeout);
    request
}

/// Records the call and waits for `go` if there is one, then ends it with
/// UNIMPLEMENTED "xyz".
fn answers(seen: &Seen, go: Option<Trigger>) -> Script {
    let seen = seen.clone();
    script(move |call| {
        let guard = seen.start(&call);
        let go = go.clone();
        async move {
            if let Some(go) = go {
                go.wait().await;
            }
            guard.finish(Status::unimplemented("xyz"))
        }
    })
}

/// A free local address, with nothing listening on it.
async fn free_addr() -> SocketAddr {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    listener.local_addr().unwrap()
}

/// Starts a server for `service` on `addr`.
async fn start_on(addr: SocketAddr, service: Script) -> Running {
    let listener = common::rebind(addr).await;
    let stop = Trigger::default();
    let mut builder = Server::builder();
    let router = builder.add_service(service);
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
}

// negative_deadline.cc: NegativeDeadline. A call whose deadline has already
// passed fails DEADLINE_EXCEEDED, and the server's handler never runs.
#[test]
fn cpp_negative_deadline_client() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(answers(&seen, None), Server::builder()).await;
        let client = client(server.addr);
        let status = unary(&client, "method", timed(Duration::ZERO)).await;
        assert_eq!(status.code(), Code::DeadlineExceeded);
        assert_eq!(seen.calls.get(), 0);
        client.inner().close();
        server.shutdown().await;
    });
}

// cancel_after_invoke.cc: DeadlineAfterInvoke3 to 6, with the client's own
// deadline: the server never answers; the call fails DEADLINE_EXCEEDED in
// time, and the server's handler is dropped.
#[test]
fn cpp_cancel_after_invoke_deadline_client() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(answers(&seen, Some(Trigger::default())), Server::builder()).await;
        let client = client(server.addr);
        let started = rt::now();
        let status = unary(&client, "method", timed(Duration::from_secs(2))).await;
        assert_eq!(status.code(), Code::DeadlineExceeded);
        assert!(rt::now() - started < Duration::from_secs(3));
        assert_eq!(seen.ended().await, End::Cancelled);
        client.inner().close();
        server.shutdown().await;
    });
}

/// Reads one message, sends one, and waits for the call to end under it.
fn read_send_hold(seen: &Seen) -> Script {
    let seen = seen.clone();
    script(move |mut call| {
        let guard = seen.start(&call);
        let seen = seen.clone();
        async move {
            match call.requests.message().await {
                Ok(Some(message)) => seen.push(message),
                Ok(None) => return guard.finish(Status::internal("no message")),
                Err(status) => return guard.finish(status),
            }
            if let Err(status) = call.responses.send_message(random(1024, 11)).await {
                return guard.finish(status);
            }
            forever().await;
            guard.finish(Status::internal("unreachable"))
        }
    })
}

/// cancel_after_accept.cc and cancel_after_round_trip.cc, the client's
/// cancel: dropping the call. The server's handler is dropped too.
async fn cancel_by_drop(close: bool) {
    let seen = Seen::default();
    let server = start(read_send_hold(&seen), Server::builder()).await;
    let channel = Endpoint::from_shared(format!("http://{}", server.addr))
        .unwrap()
        .connect_lazy();
    let mut request = Request::new(());
    request.set_timeout(Duration::from_secs(5));
    let stream = channel
        .call(&path("method"), request, 4 * 1024 * 1024)
        .await
        .unwrap();
    stream.send_message(random(1024, 10)).await.unwrap();
    if close {
        stream.close_send();
    }
    stream.headers().await.unwrap();
    assert_eq!(stream.message().await.unwrap(), Some(random(1024, 11)));
    drop(stream);
    assert_eq!(seen.ended().await, End::Cancelled, "the handler is dropped");
    assert_eq!(seen.messages(), [random(1024, 10)]);
    channel.close();
    server.shutdown().await;
}

// cancel_after_accept.cc and cancel_after_round_trip.cc: CancelAfterAccept,
// CancelAfterRoundTrip
#[test]
fn cpp_cancel_after_accept_client() {
    rt::test(|| cancel_by_drop(false));
}

// cancel_after_client_done.cc: CancelAfterClientDone
#[test]
fn cpp_cancel_after_client_done_client() {
    rt::test(|| cancel_by_drop(true));
}

/// max_concurrent_streams.cc: MaxConcurrentStreamsTimeoutOnSecond. With a
/// limit of one stream, the second call waits behind the first, and its own
/// deadline ends it before the server ever sees it. C++ first makes two
/// calls (`warm_up`), so the client knows the limit before the test.
async fn timeout_on_second(warm_up: bool) {
    let seen = Seen::default();
    let go = Trigger::default();
    let service = {
        let seen = seen.clone();
        let go = go.clone();
        script(move |call| {
            let guard = seen.start(&call);
            let wait = (call.path() != path("foo")).then(|| go.clone());
            async move {
                if let Some(go) = wait {
                    go.wait().await;
                }
                guard.finish(Status::unimplemented("xyz"))
            }
        })
    };
    let server = start(service, Server::builder().max_concurrent_streams(1)).await;
    let client = client(server.addr);
    client.inner().ready().await.unwrap();
    if warm_up {
        for _ in 0..2 {
            let status = unary(&client, "foo", timed(Duration::from_secs(5))).await;
            assert_eq!(status.code(), Code::Unimplemented);
        }
    }
    let before = seen.calls.get();
    let first = rt::spawn({
        let client = client.clone();
        async move { unary(&client, "alpha", timed(Duration::from_secs(1000))).await }
    });
    while seen.calls.get() == before {
        rt::sleep(Duration::from_millis(1)).await;
    }
    let status = unary(&client, "beta", timed(Duration::from_secs(3))).await;
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    assert_eq!(
        seen.calls.get(),
        before + 1,
        "the server never sees the second"
    );
    go.fire();
    let status = first.await.unwrap();
    assert_eq!(status.code(), Code::Unimplemented);
    assert_eq!(status.message(), "xyz");
    client.inner().close();
    server.shutdown().await;
}

// max_concurrent_streams.cc: MaxConcurrentStreamsTimeoutOnSecond
#[test]
fn cpp_max_concurrent_streams_timeout_on_second() {
    rt::test(|| timeout_on_second(true));
}

// max_concurrent_streams.cc: MaxConcurrentStreamsTimeoutOnSecond, without
// the calls before: the second call can go out before the client has the
// server's SETTINGS. The server refuses it (REFUSED_STREAM), which gRPC
// retries transparently, since the server never saw it.
#[test]
fn cpp_max_concurrent_streams_timeout_on_second_before_settings() {
    rt::test(|| timeout_on_second(false));
}

const MAX: usize = 1024;

// max_message_length.cc: MaxMessageLengthOnClientOnRequestViaChannelArg. A
// request over the client's send limit fails RESOURCE_EXHAUSTED without
// reaching the server.
#[test]
fn cpp_max_message_length_on_client_on_request() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(answers(&seen, None), Server::builder()).await;
        let client = client(server.addr).max_encoding_message_size(MAX);
        let status = unary(&client, "method", blob(Bytes::from(vec![b'a'; MAX + 1]))).await;
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert_eq!(seen.calls.get(), 0);
        client.inner().close();
        server.shutdown().await;
    });
}

// max_message_length.cc: MaxMessageLengthOnClientOnResponseViaChannelArg. A
// response over the client's receive limit fails RESOURCE_EXHAUSTED.
#[test]
fn cpp_max_message_length_on_client_on_response() {
    rt::test(|| async {
        let service = script(|mut call| async move {
            let _ = call.requests.message().await;
            match call
                .responses
                .send_message(Bytes::from(vec![b'a'; MAX + 1]))
                .await
            {
                Ok(()) => Status::ok("xyz"),
                Err(status) => status,
            }
        });
        let server = start(service, Server::builder()).await;
        let client = client(server.addr).max_decoding_message_size(MAX);
        let status = unary(&client, "method", blob(Bytes::new())).await;
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        client.inner().close();
        server.shutdown().await;
    });
}

// simple_delayed_request.cc: SimpleDelayedRequestShort. A wait-for-ready
// call starts before the server does, and goes through once it is up.
#[test]
fn cpp_simple_delayed_request() {
    rt::test(|| async {
        let addr = free_addr().await;
        let client = client(addr);
        let calling = rt::spawn({
            let client = client.clone();
            async move {
                let mut request = timed(Duration::from_secs(60));
                request.set_wait_for_ready(true);
                unary(&client, "foo", request).await
            }
        });
        rt::sleep(Duration::from_millis(200)).await;
        let seen = Seen::default();
        let server = start_on(addr, answers(&seen, None)).await;
        let status = calling.await.unwrap();
        assert_eq!(status.code(), Code::Unimplemented);
        assert_eq!(status.message(), "xyz");
        assert_eq!(*seen.method.borrow(), path("foo"));
        assert_eq!(seen.ended().await, End::Finished, "not cancelled");
        client.inner().close();
        server.shutdown().await;
    });
}

// connectivity.cc: ConnectivityWatch. The channel isn't connected until
// asked; connecting fails while there is no server; it connects once there
// is one, and is no longer connected once the server goes.
#[test]
fn cpp_connectivity() {
    rt::test(|| async {
        let addr = free_addr().await;
        let client = client(addr);
        let channel = client.inner();
        rt::sleep(Duration::from_millis(100)).await;
        assert!(!channel.is_connected(), "idle until asked");
        let status = channel.ready().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(!channel.is_connected());
        let seen = Seen::default();
        let server = start_on(addr, answers(&seen, None)).await;
        let until = rt::now() + Duration::from_secs(20);
        while channel.ready().await.is_err() && rt::now() < until {
            rt::sleep(Duration::from_millis(100)).await;
        }
        assert!(channel.is_connected());
        server.shutdown().await;
        let until = rt::now() + Duration::from_secs(10);
        while channel.is_connected() && rt::now() < until {
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            !channel.is_connected(),
            "not connected once the server goes"
        );
        channel.close();
    });
}

// disappearing_server.cc: DisappearingServer, with the client: one channel
// calls a server that then shuts down, and a new server on the same address.
#[test]
fn cpp_disappearing_server_client() {
    rt::test(|| async {
        let addr = free_addr().await;
        let client = client(addr);
        for _ in 0..2 {
            let seen = Seen::default();
            let server = start_on(addr, answers(&seen, None)).await;
            let mut request = timed(Duration::from_secs(30));
            request.set_wait_for_ready(true);
            let status = unary(&client, "method", request).await;
            assert_eq!(status.code(), Code::Unimplemented);
            assert_eq!(status.message(), "xyz");
            assert_eq!(seen.ended().await, End::Finished, "not cancelled");
            server.shutdown().await;
        }
        client.inner().close();
    });
}

// cancel_after_accept.cc: DeadlineAfterAcceptWithServiceConfig, and
// cancel_after_round_trip.cc: DeadlineAfterRoundTripWithServiceConfig. The
// deadline comes from the channel (`Endpoint::timeout`), not the call: after
// one message each way, the call fails DEADLINE_EXCEEDED and the server's
// handler is dropped.
#[test]
fn cpp_cancel_after_round_trip_deadline_from_channel() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = start(read_send_hold(&seen), Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .timeout(Duration::from_millis(500))
            .connect_lazy();
        // Connect first: the channel's deadline is about the round trip,
        // and a dial that outlasts it under load would end the call before
        // its first message.
        channel.ready().await.unwrap();
        let started = rt::now();
        let stream = channel
            .call(&path("method"), Request::new(()), 4 * 1024 * 1024)
            .await
            .unwrap();
        stream.send_message(random(100, 10)).await.unwrap();
        stream.headers().await.unwrap();
        assert_eq!(stream.message().await.unwrap(), Some(random(1024, 11)));
        let status = stream.message().await.unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        assert!(rt::now() - started < Duration::from_secs(2));
        assert_eq!(seen.ended().await, End::Cancelled, "the handler is dropped");
        drop(stream);
        channel.close();
        server.shutdown().await;
    });
}

// Not a gRPC C++ case: a response message several times the client's
// HTTP/2 stream window still arrives. The window of a message's first
// bytes goes back before the whole message has, or neither side could move.
#[test]
fn response_messages_larger_than_the_window() {
    rt::test(|| async {
        const LEN: usize = 300 * 1024;
        let service = script(|mut call| async move {
            let _ = call.requests.message().await;
            for i in 0..3u8 {
                let blob = Blob {
                    data: Bytes::from(vec![i; LEN]),
                };
                let encoded = Bytes::from(prost::Message::encode_to_vec(&blob));
                if let Err(status) = call.responses.send_message(encoded).await {
                    return status;
                }
            }
            Status::ok("")
        });
        let server = start(service, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .initial_stream_window_size(64 * 1024)
            .initial_connection_window_size(128 * 1024);
        let client = Client::new(endpoint.connect_lazy()).max_decoding_message_size(LEN + 16);
        let mut responses = client
            .server_streaming(
                timed(Duration::from_secs(10)),
                &path("big"),
                Codec::default(),
            )
            .await
            .unwrap()
            .into_inner();
        for i in 0..3u8 {
            let message = responses.message().await.unwrap().unwrap();
            assert_eq!(message.data.len(), LEN, "message {i}");
        }
        assert!(responses.message().await.unwrap().is_none());
        client.inner().close();
        server.shutdown().await;
    });
}
