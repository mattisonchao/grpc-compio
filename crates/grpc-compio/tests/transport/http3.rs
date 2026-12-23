//! grpc-compio's client against its server over HTTP/3: every call kind,
//! metadata, errors, deadlines, cancellation and flow control.

use crate::certs;
use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use common::Trigger;
use futures_util::StreamExt;
use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, ClientStream, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallHook, CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::{
    Certificate, ClientTlsConfig, CongestionControl, Error, Identity, ServerTlsConfig,
};
use grpc_compio::{Code, Request, Response, Status};

mod calls;
mod ending;
mod flow;
mod limits;
mod security;
mod wire;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
    #[prost(bytes = "vec", tag = "2")]
    pad: Vec<u8>,
}

fn num(value: i64) -> Num {
    Num {
        value,
        pad: Vec::new(),
    }
}

type Codec = ProstCodec<Num, Num>;

#[derive(Clone, Default)]
struct Svc {
    dropped: Rc<Cell<bool>>,
    /// A `/test.Svc/Slow` call is running.
    started: Rc<Cell<bool>>,
    /// What `/test.Svc/Gate` calls wait for.
    gate: Trigger,
}

struct Guard(Rc<Cell<bool>>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            // Answers with the call's authority and path in metadata.
            "/test.Svc/Head" => {
                let authority = call.authority().unwrap_or("-").to_owned();
                let path = call.path_and_query().to_owned();
                let scheme = call.uri().scheme_str().unwrap_or("-").to_owned();
                grpc.unary(call, move |req| async move {
                    let mut resp = Response::new(req.into_inner());
                    let md = resp.metadata_mut();
                    md.insert("x-authority", authority.parse().unwrap());
                    md.insert("x-path", path.parse().unwrap());
                    md.insert("x-scheme", scheme.parse().unwrap());
                    Ok(resp)
                })
                .await
            }
            // Answers with `x-big` and `x-big-t` as long as `x-header-len`
            // and `x-trailer-len` ask.
            "/test.Svc/Big" => {
                grpc.unary(call, |req| async move {
                    let len = |key: &str| -> usize {
                        req.metadata()
                            .get(key)
                            .and_then(|v| v.to_str().ok()?.parse().ok())
                            .unwrap_or(0)
                    };
                    let (header, trailer) = (len("x-header-len"), len("x-trailer-len"));
                    let mut resp = Response::new(req.into_inner());
                    if header > 0 {
                        resp.metadata_mut()
                            .insert("x-big", "v".repeat(header).parse().unwrap());
                    }
                    if trailer > 0 {
                        let mut trailers = grpc_compio::metadata::MetadataMap::new();
                        trailers.insert("x-big-t", "v".repeat(trailer).parse().unwrap());
                        resp.set_trailers(trailers);
                    }
                    Ok(resp)
                })
                .await
            }
            "/test.Svc/Echo" => {
                grpc.unary(call, |req| async move {
                    let tag = req.metadata().get("x-tag").cloned();
                    let mut resp = Response::new(req.into_inner());
                    if let Some(tag) = tag {
                        resp.metadata_mut().insert("x-tag", tag);
                    }
                    Ok(resp)
                })
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    let mut s = Status::invalid_argument("bad value");
                    s.metadata_mut()
                        .insert("x-why", MetadataValue::from_static("because"));
                    Err::<Response<Num>, _>(s)
                })
                .await
            }
            "/test.Svc/Sum" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let mut sum = 0;
                    while let Some(n) = s.message().await? {
                        sum += n.value;
                    }
                    Ok(Response::new(num(sum)))
                })
                .await
            }
            // Answers with the first message, without reading the rest.
            "/test.Svc/First" => {
                grpc.streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let first = s.message().await?.unwrap_or_default();
                    Ok(Response::new(futures_util::stream::iter([Ok(first)])))
                })
                .await
            }
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let mut items: Vec<Result<Num, Status>> =
                        (0..n.abs()).map(|i| Ok(num(i))).collect();
                    if n < 0 {
                        items.push(Err(Status::aborted("stopped")));
                    }
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s = req.into_inner();
                    Ok(Response::new(s.map(|n| {
                        n.map(|n| Num {
                            value: n.value * 2,
                            pad: n.pad,
                        })
                    })))
                })
                .await
            }
            "/test.Svc/PeerPort" => {
                grpc.unary(call, |req| async move {
                    let port = req.remote_addr().map_or(0, |addr| addr.port());
                    Ok(Response::new(num(i64::from(port))))
                })
                .await
            }
            "/test.Svc/Peers" => {
                grpc.unary(call, |req| async move {
                    let peers = req.peer_certs().map_or(0, |certs| certs.len());
                    Ok(Response::new(num(peers as i64)))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                let guard = Guard(self.dropped.clone());
                let started = self.started.clone();
                grpc.unary(call, |_req| async move {
                    let _guard = guard;
                    started.set(true);
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(num(0)))
                })
                .await
            }
            "/test.Svc/Gate" => {
                let (started, gate) = (self.started.clone(), self.gate.clone());
                grpc.unary(call, |req| async move {
                    started.set(true);
                    gate.wait().await;
                    Ok(Response::new(req.into_inner()))
                })
                .await
            }
            "/test.Svc/Slow" => {
                let started = self.started.clone();
                grpc.unary(call, |req| async move {
                    started.set(true);
                    rt::sleep(Duration::from_millis(100)).await;
                    let len = usize::try_from(req.into_inner().value).unwrap();
                    Ok(Response::new(Num {
                        value: 0,
                        pad: vec![7; len],
                    }))
                })
                .await
            }
            "/test.Svc/Forever" => {
                let guard = Guard(self.dropped.clone());
                grpc.server_streaming(call, |_req| async move {
                    let stream = futures_util::stream::unfold((0, guard), |(i, g)| async move {
                        rt::sleep(Duration::from_millis(10)).await;
                        Some((Ok(num(i)), (i + 1, g)))
                    });
                    Ok(Response::new(Box::pin(stream)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

struct Running {
    addr: SocketAddr,
    client_tls: ClientTlsConfig,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint::from_shared(format!("https://{}", self.addr))
            .unwrap()
            .http3(true)
            .tls_config(self.client_tls.clone())
            .unwrap()
    }

    fn client(&self) -> Client<Channel> {
        Client::new(self.endpoint().connect_lazy())
    }
}

async fn start(svc: Svc, server: Server) -> Running {
    let pki = certs::Pki::new();
    start_tls(svc, server, pki.server(), pki.client()).await
}

async fn start_tls(
    svc: Svc,
    server: Server,
    server_tls: ServerTlsConfig,
    client_tls: ClientTlsConfig,
) -> Running {
    let stop = Trigger::default();
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let mut server = server.tls_config(server_tls).unwrap().http3_socket(socket);
    let router = server.add_service(svc);
    let serving = rt::spawn(router.serve_with_shutdown(stop.clone().wait()));
    Running {
        addr,
        client_tls,
        stop,
        serving,
    }
}

/// Waits up to five seconds for `flag`: a loaded machine can take more than
/// one to see a reset and drop the handler.
async fn eventually(flag: &Cell<bool>) -> bool {
    for _ in 0..500 {
        if flag.get() {
            return true;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    flag.get()
}

/// The codes the server's calls ended with.
#[derive(Clone, Default)]
struct Ends(std::sync::Arc<std::sync::Mutex<Vec<Code>>>);

struct EndSpan(Ends);

impl CallObserver for Ends {
    type Span = EndSpan;

    fn on_start(&self, _call: &CallInfo<'_>) -> EndSpan {
        EndSpan(self.clone())
    }
}

impl CallSpan for EndSpan {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.0.0.lock().unwrap().push(status.code());
    }
}

/// The client port the server sees for a call: a new one once the client
/// has dialed a new connection.
async fn peer_port(c: &Client<Channel>) -> i64 {
    c.unary(Request::new(num(0)), "/test.Svc/PeerPort", Codec::default())
        .await
        .unwrap()
        .into_inner()
        .value
}

/// Two calls a second apart, from a client whose endpoint `client` sets
/// up: whether the second went over a new connection.
async fn redialed_after_a_quiet_second(client: Endpoint) -> bool {
    let c = Client::new(client.connect_lazy());
    let first = peer_port(&c).await;
    rt::sleep(Duration::from_secs(1)).await;
    let second = peer_port(&c).await;
    c.inner().close();
    first != second
}

#[test]
fn the_servers_idle_timeout_closes_a_quiet_connection() {
    rt::test(|| async {
        let quiet = Duration::from_millis(300);
        let server = start(Svc::default(), Server::builder().http3_idle_timeout(quiet)).await;
        // A client that doesn't ping within the timeout.
        let client = server
            .endpoint()
            .http2_keep_alive_interval(Duration::from_secs(3600));
        assert!(redialed_after_a_quiet_second(client).await);
        server.shutdown().await;
    });
}

#[test]
fn the_clients_idle_timeout_closes_a_quiet_connection() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let client = server
            .endpoint()
            .http3_idle_timeout(Duration::from_millis(300))
            .http2_keep_alive_interval(Duration::from_secs(3600));
        assert!(redialed_after_a_quiet_second(client).await);
        // Without a keep-alive interval, the client pings within its idle
        // timeout and keeps the connection.
        let client = server
            .endpoint()
            .http3_idle_timeout(Duration::from_millis(300));
        assert!(!redialed_after_a_quiet_second(client).await);
        server.shutdown().await;
    });
}

#[test]
fn every_congestion_controller_carries_calls() {
    rt::test(|| async {
        for control in [
            CongestionControl::Cubic,
            CongestionControl::NewReno,
            CongestionControl::Bbr,
        ] {
            let server = start(
                Svc::default(),
                Server::builder().http3_congestion_control(control),
            )
            .await;
            let c = Client::new(
                server
                    .endpoint()
                    .http3_congestion_control(control)
                    .connect_lazy(),
            );
            let input = futures_util::stream::iter((1..=20).map(num));
            let resp = c
                .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
                .await
                .unwrap();
            let mut s = resp.into_inner();
            let mut got = 0;
            while let Some(n) = s.message().await.unwrap() {
                got += n.value;
            }
            assert_eq!(got, 420, "{control:?}");
            c.inner().close();
            server.shutdown().await;
        }
    });
}

/// A resolver that gives one update, then nothing.
struct OneUpdate(Option<ResolverUpdate>);

impl NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

/// An endpoint whose first address doesn't answer over UDP (nothing
/// listens, and nothing says so, as `::1` for a server on `127.0.0.1`):
/// the dial doesn't wait on it, and connects to the next address (#154).
#[test]
fn a_silent_first_address_doesnt_hold_up_the_next() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        // Takes the client's datagrams and never answers.
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addresses = [silent.local_addr().unwrap(), server.addr];
        let update = ResolverUpdate::new(vec![ResolvedEndpoint::new(addresses)]);
        let channel = Channel::balance_with(
            server.endpoint(),
            OneUpdate(Some(update)),
            Policy::default(),
        );
        let started = rt::now();
        let reply = Client::new(channel.clone())
            .unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(
            reply.remote_addr(),
            Some(server.addr),
            "the answering address"
        );
        assert_eq!(reply.into_inner().value, 7);
        assert!(
            rt::now() - started < Duration::from_secs(2),
            "waited {:?} on the silent address",
            rt::now() - started
        );
        channel.close();
        server.shutdown().await;
    });
}

/// An HTTP/3 server under a certificate of another authority, on its own
/// port: what a client of `certs::Pki` fails to dial. Returns its address,
/// its stop, and its task.
fn stranger() -> (SocketAddr, Trigger, rt::JoinHandle<Result<(), Error>>) {
    let pki = certs::Pki::new();
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = Server::builder()
        .http3_socket(socket)
        .tls_config(pki.server())
        .unwrap();
    let serving = rt::spawn(
        server
            .add_service(Svc::default())
            .serve_with_shutdown(stop.clone().wait()),
    );
    (addr, stop, serving)
}

/// Every address of an endpoint fails its dial (here, an untrusted
/// certificate at each): the race ends once the last attempt has failed,
/// and the call fails `Unavailable`.
#[test]
fn a_dial_whose_every_address_fails_ends_unavailable() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let (a, stop_a, serving_a) = stranger();
        let (b, stop_b, serving_b) = stranger();
        let update = ResolverUpdate::new(vec![ResolvedEndpoint::new([a, b])]);
        let endpoint = server.endpoint().connect_timeout(Duration::from_secs(10));
        let channel = Channel::balance_with(endpoint, OneUpdate(Some(update)), Policy::default());
        let error = Client::new(channel.clone())
            .unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error:?}");
        channel.close();
        for (stop, serving) in [(stop_a, serving_a), (stop_b, serving_b)] {
            stop.fire();
            serving.await.unwrap().unwrap();
        }
        server.shutdown().await;
    });
}

/// A server whose shutdown grace passes with a call still running closes
/// the connection (H3_NO_ERROR) under the client: the call fails, and the
/// client ends the connection as closed, not as a drain.
#[test]
fn a_shutdown_grace_closes_the_connection_under_a_running_call() {
    rt::test(|| async {
        let svc = Svc::default();
        let started = svc.started.clone();
        let server = start(
            svc,
            Server::builder().shutdown_grace(Duration::from_millis(200)),
        )
        .await;
        let c = server.client();
        let call = rt::spawn({
            let c = c.clone();
            async move {
                c.unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
                    .await
            }
        });
        assert!(eventually(&started).await, "the call runs");
        server.stop.fire();
        let ended = rt::timeout(Duration::from_secs(10), call)
            .await
            .expect("the call ends with the shutdown")
            .unwrap();
        assert!(ended.is_err(), "{ended:?}");
        server.serving.await.unwrap().unwrap();
        c.inner().close();
    });
}
