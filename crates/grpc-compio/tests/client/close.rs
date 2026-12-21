//! Closing or shutting down a channel with calls in flight ends each of
//! them promptly with CANCELLED, whichever way it waits: for its response,
//! to send, or for a connection or a pick; shutting down also fails every
//! later call.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::ConnectivityState;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::ManualResolver;
use grpc_compio::client::{Channel, ClientStream, Endpoint, GrpcService};
use grpc_compio::server::Call;
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, Status, rt};

use crate::common::script::{End, Seen, forever, path, random, script};
use crate::common::{Running, start};

/// How long a call may take to end once its channel is closed.
const PROMPTLY: Duration = Duration::from_secs(3);

/// A server whose handlers hold their calls: `Hold` reads and sends
/// nothing; `Head` sends its headers and one message, then holds.
async fn holding(seen: &Seen) -> Running {
    let seen = seen.clone();
    let service = script(move |mut call: Call| {
        let guard = seen.start(&call);
        async move {
            if call.path() == path("Head") {
                call.responses.send_headers();
                let _ = call
                    .responses
                    .send_message(Bytes::from_static(b"first"))
                    .await;
            }
            forever().await;
            guard.finish(Status::internal("unreachable"))
        }
    });
    start(service, Server::builder()).await
}

fn channel(running: &Running) -> Channel {
    Endpoint::from_shared(format!("http://{}", running.addr))
        .unwrap()
        .connect_lazy()
}

async fn open(channel: &Channel, method: &str) -> ClientStream {
    channel
        .call(&path(method), Request::new(()), 4 * 1024 * 1024)
        .await
        .unwrap()
}

/// Waits until the server has `n` calls running.
async fn running(seen: &Seen, n: usize) {
    for _ in 0..500 {
        if seen.running.get() >= n {
            return;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("the server has {} of {n} calls", seen.running.get());
}

/// Runs `work` on a task of its own, so the test can close the channel
/// while it waits, and gives back what it ended with.
fn spawn<T: 'static>(work: impl Future<Output = T> + 'static) -> Rc<RefCell<Option<T>>> {
    let out = Rc::new(RefCell::new(None));
    let slot = out.clone();
    rt::spawn(async move {
        let result = work.await;
        *slot.borrow_mut() = Some(result);
    })
    .detach();
    out
}

/// Waits up to `PROMPTLY` for `slot` to fill.
async fn ended<T>(slot: &Rc<RefCell<Option<T>>>, what: &str) -> T {
    let deadline = rt::now() + PROMPTLY;
    while rt::now() < deadline {
        if let Some(value) = slot.borrow_mut().take() {
            return value;
        }
        rt::sleep(Duration::from_millis(5)).await;
    }
    panic!("{what}: still waiting {PROMPTLY:?} after the channel was closed");
}

fn assert_cancelled<T: std::fmt::Debug>(result: Result<T, Status>, what: &str) {
    match result {
        Err(status) => assert_eq!(status.code(), Code::Cancelled, "{what}: {status:?}"),
        Ok(value) => panic!("{what}: succeeded with {value:?}, want CANCELLED"),
    }
}

#[test]
fn unary_waiting_for_its_response() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        let stream = open(&channel, "Hold").await;
        stream.send_message(Bytes::from_static(b"x")).await.unwrap();
        stream.close_send();
        running(&seen, 1).await;
        let result = spawn(async move { stream.headers().await.map(|_| ()) });
        channel.close();
        assert_cancelled(ended(&result, "the response head").await, "unary");
        server.shutdown().await;
    });
}

#[test]
fn server_stream_waiting_for_a_message() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        let stream = open(&channel, "Head").await;
        stream.send_message(Bytes::from_static(b"x")).await.unwrap();
        stream.close_send();
        stream.headers().await.unwrap();
        assert_eq!(
            stream.message().await.unwrap().as_deref(),
            Some(&b"first"[..])
        );
        let result = spawn(async move { stream.message().await });
        channel.close();
        assert_cancelled(ended(&result, "the next message").await, "server streaming");
        server.shutdown().await;
    });
}

/// Sends until the server's window is full (the handler reads nothing), so
/// the last send waits.
async fn send_until_blocked(stream: &ClientStream) -> Result<(), Status> {
    for i in 0..1024 {
        stream.send_message(random(256 * 1024, i)).await?;
    }
    panic!("256 MiB went out to a server that reads nothing");
}

#[test]
fn client_stream_waiting_to_send() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        let stream = Rc::new(open(&channel, "Hold").await);
        running(&seen, 1).await;
        let sending = spawn({
            let stream = stream.clone();
            async move { send_until_blocked(&stream).await }
        });
        rt::sleep(Duration::from_millis(100)).await;
        assert!(sending.borrow().is_none(), "the send should be waiting");
        channel.close();
        assert_cancelled(ended(&sending, "the send").await, "client streaming send");
        assert_cancelled(
            stream.headers().await.map(|_| ()),
            "client streaming response",
        );
        server.shutdown().await;
    });
}

#[test]
fn bidi_stream_waiting_both_ways() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        let stream = Rc::new(open(&channel, "Head").await);
        stream.headers().await.unwrap();
        stream.message().await.unwrap();
        let reading = spawn({
            let stream = stream.clone();
            async move { stream.message().await }
        });
        let sending = spawn({
            let stream = stream.clone();
            async move { send_until_blocked(&stream).await }
        });
        rt::sleep(Duration::from_millis(100)).await;
        assert!(reading.borrow().is_none() && sending.borrow().is_none());
        channel.close();
        assert_cancelled(ended(&reading, "the read").await, "bidi read");
        assert_cancelled(ended(&sending, "the send").await, "bidi send");
        server.shutdown().await;
    });
}

#[test]
fn call_waiting_for_a_connection() {
    rt::test(|| async {
        // Nothing listens there; the call waits for ready.
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let result = spawn({
            let channel = channel.clone();
            async move {
                let mut request = Request::new(());
                request.set_wait_for_ready(true);
                channel.call(&path("Hold"), request, 1024).await.map(|_| ())
            }
        });
        rt::sleep(Duration::from_millis(100)).await;
        assert!(result.borrow().is_none(), "the call should be waiting");
        channel.close();
        assert_cancelled(
            ended(&result, "the queued call").await,
            "waiting for a connection",
        );
    });
}

#[test]
fn call_waiting_for_a_pick() {
    rt::test(|| async {
        // The resolver never answers: the call waits for addresses.
        let resolver = ManualResolver::new();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://test"),
            resolver.clone(),
            Policy::RoundRobin,
        );
        let result = spawn({
            let channel = channel.clone();
            async move {
                channel
                    .call(&path("Hold"), Request::new(()), 1024)
                    .await
                    .map(|_| ())
            }
        });
        rt::sleep(Duration::from_millis(100)).await;
        assert!(result.borrow().is_none(), "the call should be waiting");
        channel.close();
        assert_cancelled(
            ended(&result, "the queued call").await,
            "waiting for a pick",
        );
    });
}

#[test]
fn a_closed_channel_calls_again() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        let stream = open(&channel, "Hold").await;
        running(&seen, 1).await;
        let result = spawn(async move { stream.headers().await.map(|_| ()) });
        channel.close();
        assert_cancelled(ended(&result, "the response head").await, "unary");
        // The next call dials again.
        let stream = open(&channel, "Head").await;
        stream.headers().await.unwrap();
        channel.close();
        server.shutdown().await;
    });
}

/// What a raw h2 server saw of a client's call and connection.
#[derive(Default)]
struct Wire {
    /// How the call's request stream ended.
    stream: Option<String>,
    /// How the connection ended.
    connection: Option<String>,
}

/// An h2 server that answers one call's headers and then records how its
/// request stream and the connection end.
async fn h2_observer() -> (std::net::SocketAddr, Rc<RefCell<Wire>>) {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let wire = Rc::new(RefCell::new(Wire::default()));
    let seen = wire.clone();
    rt::spawn(async move {
        let (io, _) = listener.accept().await.unwrap();
        let mut connection = h2::server::handshake(io).await.unwrap();
        loop {
            match connection.accept().await {
                Some(Ok((request, mut respond))) => {
                    let head = http::Response::builder()
                        .header("content-type", "application/grpc")
                        .body(())
                        .unwrap();
                    let _send = respond.send_response(head, false).unwrap();
                    let seen = seen.clone();
                    rt::spawn(async move {
                        let _send = _send;
                        let mut body = request.into_body();
                        let ended = loop {
                            match body.data().await {
                                Some(Ok(_)) => continue,
                                Some(Err(e)) if e.is_reset() => {
                                    break format!("reset {:?}", e.reason());
                                }
                                Some(Err(e)) => break format!("error {e}"),
                                None => break "end".to_owned(),
                            }
                        };
                        seen.borrow_mut().stream = Some(ended);
                    })
                    .detach();
                }
                Some(Err(e)) if e.is_go_away() => {
                    seen.borrow_mut().connection = Some(format!("goaway {:?}", e.reason()));
                    break;
                }
                Some(Err(e)) => {
                    seen.borrow_mut().connection = Some(format!("error {e}"));
                    break;
                }
                None => {
                    seen.borrow_mut().connection = Some("goaway".to_owned());
                    break;
                }
            }
        }
    })
    .detach();
    (addr, wire)
}

/// On the wire, as grpc-go's Close: each open stream is reset with CANCEL,
/// then the connection ends with GOAWAY, so the server sees every call end.
#[test]
fn close_resets_each_stream_then_sends_goaway() {
    rt::test(|| async {
        let (addr, wire) = h2_observer().await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let stream = open(&channel, "Hold").await;
        stream.headers().await.unwrap();
        let reading = spawn(async move { stream.message().await });
        rt::sleep(Duration::from_millis(50)).await;
        channel.close();
        assert_cancelled(ended(&reading, "the read").await, "read");
        let deadline = rt::now() + PROMPTLY;
        while wire.borrow().connection.is_none() && rt::now() < deadline {
            rt::sleep(Duration::from_millis(5)).await;
        }
        let wire = wire.borrow();
        assert_eq!(wire.stream.as_deref(), Some("reset Some(CANCEL)"));
        assert_eq!(wire.connection.as_deref(), Some("goaway"));
    });
}

/// A client with an open bidi stream shuts its channel down while it keeps
/// the stream; the server sees the call cancelled, and its graceful stop
/// finishes promptly rather than waiting for the call.
#[test]
fn shutdown_lets_the_server_stop_gracefully() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        let stream = Rc::new(open(&channel, "Head").await);
        stream.headers().await.unwrap();
        stream.message().await.unwrap();
        let reading = spawn({
            let stream = stream.clone();
            async move { stream.message().await }
        });
        channel.shutdown();
        assert_cancelled(ended(&reading, "the read").await, "bidi read");
        assert_eq!(seen.ended().await, End::Cancelled, "the server's handler");
        let stopped = rt::timeout(PROMPTLY, server.shutdown()).await;
        assert!(stopped.is_ok(), "the server's graceful stop waited");
        drop(stream);
    });
}

/// Every call ends CANCELLED: in flight (each kind, each way it waits),
/// queued for a connection, and every later one, even one that waits for
/// ready. The channel's state is SHUTDOWN from then on.
#[test]
fn shutdown_cancels_every_call_for_good() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        let unary = open(&channel, "Hold").await;
        unary.send_message(Bytes::from_static(b"x")).await.unwrap();
        unary.close_send();
        let bidi = Rc::new(open(&channel, "Head").await);
        bidi.headers().await.unwrap();
        bidi.message().await.unwrap();
        running(&seen, 2).await;
        let waiting_head = spawn(async move { unary.headers().await.map(|_| ()) });
        let reading = spawn({
            let bidi = bidi.clone();
            async move { bidi.message().await }
        });
        let sending = spawn({
            let bidi = bidi.clone();
            async move { send_until_blocked(&bidi).await }
        });
        rt::sleep(Duration::from_millis(100)).await;
        channel.shutdown();
        assert_cancelled(ended(&waiting_head, "the head").await, "unary");
        assert_cancelled(ended(&reading, "the read").await, "bidi read");
        assert_cancelled(ended(&sending, "the send").await, "bidi send");
        assert_eq!(channel.state(true), ConnectivityState::Shutdown);
        for wait_for_ready in [false, true] {
            let mut request = Request::new(());
            request.set_wait_for_ready(wait_for_ready);
            let later = channel.call(&path("Hold"), request, 1024).await;
            assert_cancelled(later.map(|_| ()), "a later call");
        }
        assert_cancelled(channel.ready().await, "ready");
        // `close` doesn't bring it back.
        channel.close();
        assert_eq!(channel.state(true), ConnectivityState::Shutdown);
        seen.idle().await;
        server.shutdown().await;
    });
}

#[test]
fn shutdown_ends_calls_waiting_for_a_connection_or_a_pick() {
    rt::test(|| async {
        let refused = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let resolver = ManualResolver::new();
        let unresolved = Channel::balance_with(
            Endpoint::from_static("http://test"),
            resolver.clone(),
            Policy::RoundRobin,
        );
        let mut waiting = Vec::new();
        for channel in [&refused, &unresolved] {
            waiting.push(spawn({
                let channel = channel.clone();
                async move {
                    let mut request = Request::new(());
                    request.set_wait_for_ready(true);
                    channel.call(&path("Hold"), request, 1024).await.map(|_| ())
                }
            }));
        }
        rt::sleep(Duration::from_millis(100)).await;
        assert!(waiting.iter().all(|call| call.borrow().is_none()));
        refused.shutdown();
        unresolved.shutdown();
        for call in &waiting {
            assert_cancelled(ended(call, "the queued call").await, "queued");
        }
        assert_eq!(unresolved.state(true), ConnectivityState::Shutdown);
    });
}

/// A channel shut down before its first call never dials.
#[test]
fn shutdown_before_any_call() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        channel.shutdown();
        let call = channel.call(&path("Hold"), Request::new(()), 1024).await;
        assert_cancelled(call.map(|_| ()), "the first call");
        assert_eq!(channel.state(true), ConnectivityState::Shutdown);
        assert_eq!(seen.calls.get(), 0);
        server.shutdown().await;
    });
}

/// A connection the server drops is no close: its calls end UNAVAILABLE.
#[test]
fn a_connection_lost_from_the_server_is_unavailable() {
    rt::test(|| async {
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let drop_it = crate::common::Trigger::default();
        rt::spawn({
            let drop_it = drop_it.clone();
            async move {
                let (io, _) = listener.accept().await.unwrap();
                let mut connection = h2::server::handshake(io).await.unwrap();
                let (_request, mut respond) = connection.accept().await.unwrap().unwrap();
                let head = http::Response::builder()
                    .header("content-type", "application/grpc")
                    .body(())
                    .unwrap();
                let _send = respond.send_response(head, false).unwrap();
                // Drive the connection until told to drop it.
                let wait = drop_it.wait();
                let drive = async { while connection.accept().await.is_some() {} };
                futures_util::future::select(std::pin::pin!(wait), std::pin::pin!(drive)).await;
            }
        })
        .detach();
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let stream = open(&channel, "Hold").await;
        stream.headers().await.unwrap();
        let reading = spawn(async move { stream.message().await });
        rt::sleep(Duration::from_millis(50)).await;
        drop_it.fire();
        match ended(&reading, "the read").await {
            Err(status) => assert_eq!(status.code(), Code::Unavailable, "{status:?}"),
            Ok(message) => panic!("read {message:?}, want UNAVAILABLE"),
        }
    });
}

/// A message sent after the request ended fails UNAVAILABLE, compressed or
/// not.
#[test]
fn sends_after_the_request_ended_fail() {
    rt::test(|| async {
        let seen = Seen::default();
        let server = holding(&seen).await;
        let channel = channel(&server);
        let stream = open(&channel, "Hold").await;
        stream.close_send();
        let plain = stream.send_message(Bytes::from_static(b"x")).await;
        assert_eq!(plain.unwrap_err().code(), Code::Unavailable);
        let compressed = stream
            .send_compressed_message(Bytes::from_static(b"x"))
            .await;
        assert_eq!(compressed.unwrap_err().code(), Code::Unavailable);
        drop(stream);
        channel.close();
        server.shutdown().await;
    });
}
