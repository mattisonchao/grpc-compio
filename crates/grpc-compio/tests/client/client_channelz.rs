//! A client channel registered with channelz: it reports its calls, its
//! state, its resolver's results, and its subchannels with their sockets
//! and failed connections.

use std::time::Duration;

use bytes::Bytes;
use grpc_compio::channelz::{ChannelInfo, Channelz, Severity};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::ManualResolver;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::server::{Call, Server};
use grpc_compio::{Code, ConnectivityState, Request, Status, rt};

use crate::common::script::{path, script};
use crate::common::{Refusing, Running, start};

/// A server whose `Ok` answers OK and whose other methods fail.
async fn server() -> Running {
    let service = script(|mut call: Call| async move {
        let _ = call.requests.message().await;
        if call.path() == path("Ok") {
            call.responses.send_headers();
            let _ = call.responses.send_message(Bytes::from_static(b"ok")).await;
            Status::new(Code::Ok, "")
        } else {
            Status::internal("failed by the test")
        }
    });
    start(service, Server::builder()).await
}

fn endpoint(addr: std::net::SocketAddr, channelz: &Channelz) -> Endpoint {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .channelz(channelz)
}

/// One call of `method`; its status.
async fn call(channel: &Channel, method: &str) -> Result<(), Status> {
    let stream = channel
        .call(&path(method), Request::new(()), 4 * 1024 * 1024)
        .await?;
    stream.send_message(Bytes::from_static(b"x")).await?;
    stream.close_send();
    while stream.message().await?.is_some() {}
    Ok(())
}

/// The one top-level channel of `channelz`.
async fn only_channel(channelz: &Channelz) -> ChannelInfo {
    let mut page = channelz.top_channels(0, 0).await;
    assert_eq!(page.items.len(), 1, "{:?}", page.items);
    page.items.remove(0)
}

/// Waits up to a few seconds for `check` to hold of the only channel.
async fn channel_until(channelz: &Channelz, check: impl Fn(&ChannelInfo) -> bool) -> ChannelInfo {
    for _ in 0..500 {
        let page = channelz.top_channels(0, 0).await;
        if let [info] = &page.items[..]
            && check(info)
        {
            return info.clone();
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("never held: {:?}", channelz.top_channels(0, 0).await.items);
}

fn traced(info: &ChannelInfo, severity: Severity, description: &str) -> bool {
    info.trace
        .events
        .iter()
        .any(|e| e.severity == severity && e.description == description)
}

/// The channel counts its calls, ready; its subchannel counts them too,
/// and its socket counts the streams.
#[test]
fn a_channel_counts_its_calls_on_its_subchannel_and_socket() {
    rt::test(|| async {
        let server = server().await;
        let channelz = Channelz::new();
        let channel = endpoint(server.addr, &channelz).connect_lazy();
        call(&channel, "Ok").await.unwrap();
        let failed = call(&channel, "Fail").await.unwrap_err();
        assert_eq!(failed.code(), Code::Internal);

        let info = only_channel(&channelz).await;
        assert_eq!(info.target, format!("http://{}/", server.addr));
        assert_eq!(info.state, ConnectivityState::Ready);
        assert_eq!(
            (info.calls.started, info.calls.succeeded, info.calls.failed),
            (2, 1, 1)
        );
        assert_eq!(info.subchannels.len(), 1, "{info:?}");
        let sub = channelz
            .subchannel_info(info.subchannels[0].id)
            .await
            .unwrap();
        assert_eq!(sub.target, info.target);
        assert_eq!(sub.state, ConnectivityState::Ready);
        assert_eq!(
            (sub.calls.started, sub.calls.succeeded, sub.calls.failed),
            (2, 1, 1)
        );
        assert_eq!(sub.sockets.len(), 1, "{sub:?}");
        let socket = channelz.socket_info(sub.sockets[0].id).await.unwrap();
        assert_eq!(socket.remote, Some(server.addr));
        assert_eq!(socket.stats.streams_started, 2);
        assert_eq!(
            socket.stats.streams_succeeded + socket.stats.streams_failed,
            2
        );
        channel.shutdown();
        server.shutdown().await;
    });
}

/// A channel on a resolver traces each result: a failure, then a list.
#[test]
fn a_channel_traces_its_resolver_results() {
    rt::test(|| async {
        let server = server().await;
        let channelz = Channelz::new();
        let resolver = ManualResolver::new();
        let channel = Channel::balance_with(
            endpoint(server.addr, &channelz),
            resolver.clone(),
            Policy::RoundRobin,
        );
        // The first call starts the channel, and waits for addresses.
        let first = rt::spawn({
            let channel = channel.clone();
            async move {
                let mut request = Request::new(());
                request.set_wait_for_ready(true);
                let stream = channel.call(&path("Ok"), request, 4 * 1024 * 1024).await?;
                stream.send_message(Bytes::from_static(b"x")).await?;
                stream.close_send();
                while stream.message().await?.is_some() {}
                Ok::<(), Status>(())
            }
        });
        resolver.fail("no such host");
        channel_until(&channelz, |info| {
            traced(
                info,
                Severity::Warning,
                "Resolution failed: name resolver error: no such host",
            )
        })
        .await;
        resolver.update([server.addr]);
        first.await.unwrap().unwrap();
        let info = only_channel(&channelz).await;
        assert!(
            traced(&info, Severity::Info, "Resolution returned 1 addresses"),
            "{info:?}"
        );
        assert_eq!(info.calls.succeeded, 1);
        channel.shutdown();
        server.shutdown().await;
    });
}

/// A subchannel that can't connect reports TRANSIENT_FAILURE and traces
/// why.
#[test]
fn a_subchannel_traces_its_failed_connection() {
    rt::test(|| async {
        let refusing = Refusing::new("10.0.9.1");
        let channelz = Channelz::new();
        let channel = endpoint(refusing.addr, &channelz).connect_lazy();
        let status = call(&channel, "Ok").await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        let info = channel_until(&channelz, |info| {
            info.state == ConnectivityState::TransientFailure
        })
        .await;
        assert_eq!(info.calls.failed, 1);
        let sub = channelz
            .subchannel_info(info.subchannels[0].id)
            .await
            .unwrap();
        assert_eq!(sub.state, ConnectivityState::TransientFailure);
        assert!(
            sub.trace
                .events
                .iter()
                .any(|e| e.severity == Severity::Warning
                    && e.description.starts_with("Connection failed: ")),
            "{sub:?}"
        );
        channel.shutdown();
    });
}

/// The socket of a channel's connection shows the stream limit the server
/// set, the keep-alive pings sent, and the GOAWAY the server sent when it
/// shut down.
#[test]
fn a_socket_shows_the_servers_limit_pings_and_goaway() {
    rt::test(|| async {
        let service = script(|_call: Call| async move { Status::new(Code::Ok, "") });
        let server = start(
            service,
            Server::builder()
                .max_concurrent_streams(16)
                .http2_keepalive_min_time(Duration::from_millis(10))
                .http2_keepalive_permit_without_stream(true),
        )
        .await;
        let channelz = Channelz::new();
        let channel = endpoint(server.addr, &channelz)
            .http2_keep_alive_interval(Duration::from_millis(100))
            .keep_alive_while_idle(true)
            .connect_lazy();
        channel.ready().await.unwrap();
        let info = only_channel(&channelz).await;
        let sub = channelz
            .subchannel_info(info.subchannels[0].id)
            .await
            .unwrap();
        let socket = sub.sockets[0].id;
        let mut seen = None;
        for _ in 0..500 {
            let stats = channelz.socket_info(socket).await.unwrap().stats;
            if stats.peer_max_concurrent_streams.is_some() && stats.keepalives_sent > 0 {
                seen = Some(stats);
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        let stats = seen.expect("the server's limit and a ping");
        assert_eq!(stats.peer_max_concurrent_streams, Some(16));

        server.shutdown().await;
        // The GOAWAY ends the connection; the channel goes idle.
        channel_until(&channelz, |info| info.state != ConnectivityState::Ready).await;
        channel.shutdown();
    });
}

/// A channel with no calls for its idle timeout shows IDLE.
#[test]
fn an_idle_channel_shows_idle() {
    rt::test(|| async {
        let server = server().await;
        let channelz = Channelz::new();
        let channel = endpoint(server.addr, &channelz)
            .idle_timeout(Duration::from_millis(100))
            .connect_lazy();
        call(&channel, "Ok").await.unwrap();
        channel_until(&channelz, |info| info.state == ConnectivityState::Idle).await;
        channel.shutdown();
        server.shutdown().await;
    });
}

/// A server that refuses the first stream (REFUSED_STREAM: never
/// processed) and answers every later one OK, with an empty message.
async fn refuses_the_first_stream() -> std::net::SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        let mut refused = false;
        while let Ok((io, _)) = listener.accept().await {
            let Ok(mut conn) = h2::server::handshake(io).await else {
                continue;
            };
            while let Some(Ok((_request, mut respond))) = conn.accept().await {
                if !std::mem::replace(&mut refused, true) {
                    respond.send_reset(h2::Reason::REFUSED_STREAM);
                    continue;
                }
                let response = http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(())
                    .unwrap();
                let mut send = respond.send_response(response, false).unwrap();
                send.send_data(Bytes::from_static(&[0, 0, 0, 0, 0]), false)
                    .unwrap();
                let mut trailers = http::HeaderMap::new();
                trailers.insert("grpc-status", "0".parse().unwrap());
                send.send_trailers(trailers).unwrap();
            }
        }
    })
    .detach();
    addr
}

/// A refused stream is retried transparently: channelz counts one call,
/// started and succeeded once, on the channel and on its subchannel, and
/// two streams on the socket, the refused one failed, as gRPC C++ counts
/// each HTTP/2 stream (#206).
#[test]
fn a_transparent_retry_counts_one_call_and_two_streams() {
    rt::test(|| async {
        let addr = refuses_the_first_stream().await;
        let channelz = Channelz::new();
        let channel = endpoint(addr, &channelz).connect_lazy();
        call(&channel, "Ok").await.unwrap();
        let info = only_channel(&channelz).await;
        assert_eq!(
            (info.calls.started, info.calls.succeeded, info.calls.failed),
            (1, 1, 0)
        );
        let sub = channelz
            .subchannel_info(info.subchannels[0].id)
            .await
            .unwrap();
        assert_eq!(
            (sub.calls.started, sub.calls.succeeded, sub.calls.failed),
            (1, 1, 0)
        );
        let socket = channelz.socket_info(sub.sockets[0].id).await.unwrap();
        assert_eq!(
            (
                socket.stats.streams_started,
                socket.stats.streams_succeeded,
                socket.stats.streams_failed
            ),
            (2, 1, 1)
        );
        channel.shutdown();
    });
}
