//! Serving on several cores, each a thread with its own runtime.

use std::collections::HashSet;
use std::future::Future;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Core, CoreId};
use grpc_compio::rt;
use grpc_compio::server::serve_per_core;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{PerCoreServer, Router, Server};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

/// Answers with where the handler ran and the core the service was built
/// for.
struct WhoAmI {
    core: CoreId,
}

impl NamedService for WhoAmI {
    const NAME: &'static str = "test.WhoAmI";
}

/// Where this code runs: its thread's name, as `PerCoreServer` names its
/// threads.
fn running_on() -> String {
    std::thread::current().name().unwrap_or("?").to_owned()
}

impl Service for WhoAmI {
    async fn call(&self, call: Call) -> Status {
        let core = self.core.get();
        Grpc::new(ProstCodec::<Msg, Msg>::default())
            .unary(call, |_req| async move {
                Ok(Response::new(Msg {
                    text: format!("{}/{core}", running_on()),
                }))
            })
            .await
    }
}

/// Asks `addr` over `connections` connections; returns each answer.
async fn ask(addr: std::net::SocketAddr, connections: usize) -> HashSet<String> {
    let mut seen = HashSet::new();
    // Many connections, so the kernel spreads them
    // across the cores' sockets.
    for _ in 0..connections {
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
        // The handler runs on the core its service was built for.
        let (thread, core) = reply.split_once('/').unwrap();
        assert_eq!(thread, format!("grpc-compio-core-{core}"));
        seen.insert(reply);
        client.inner().close();
    }
    seen
}

/// Runs `body` where `PerCoreServer::start` can start `cores` cores: on the
/// test's thread.
async fn with_cores<T: 'static>(_cores: usize, body: impl Future<Output = T> + 'static) -> T {
    body.await
}

fn who_am_i(core: Core) -> Router {
    Server::builder().add_service(WhoAmI { core: core.id() })
}

#[test]
fn started_cores_each_take_connections() {
    rt::test(|| {
        with_cores(4, async {
            let server = PerCoreServer::start(4, "127.0.0.1:0".parse().unwrap(), who_am_i)
                .await
                .unwrap();
            let seen = ask(server.local_addr().expect("a shared address"), 64).await;
            if cfg!(target_os = "linux") {
                assert!(
                    seen.len() > 1,
                    "connections reached several cores: {seen:?}"
                );
            }
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn started_cores_hold_the_port() {
    rt::test(|| {
        with_cores(2, async {
            let server = PerCoreServer::start(2, "127.0.0.1:0".parse().unwrap(), who_am_i)
                .await
                .unwrap();
            // A plain listener (without SO_REUSEPORT) on the same port fails.
            assert!(
                rt::TcpListener::bind(server.local_addr().expect("a shared address"))
                    .await
                    .is_err()
            );
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

#[test]
fn start_on_a_port_in_use_fails() {
    rt::test(|| {
        with_cores(2, async {
            let taken = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = taken.local_addr().unwrap();
            let err = PerCoreServer::start(2, addr, who_am_i).await.unwrap_err();
            assert!(matches!(err, Error::Bind { .. }), "{err:?}");
        })
    });
}

#[test]
fn calls_spread_across_cores_and_stay_on_their_core() {
    let server = serve_per_core(4, "127.0.0.1:0".parse().unwrap(), who_am_i).unwrap();
    let seen = rt::block_on(ask(server.local_addr().expect("a shared address"), 64));
    if cfg!(target_os = "linux") {
        assert!(
            seen.len() > 1,
            "connections reached several cores: {seen:?}"
        );
    }
    server.shutdown();
    server.join().unwrap();
}

#[test]
fn port_in_use_fails_at_once() {
    let a = serve_per_core(2, "127.0.0.1:0".parse().unwrap(), who_am_i).unwrap();
    // A plain listener (without SO_REUSEPORT) on the same port fails.
    assert!(std::net::TcpListener::bind(a.local_addr().unwrap()).is_err());
    a.shutdown();
    a.join().unwrap();
}

#[test]
fn wait_sees_threaded_cores_stop() {
    let a = serve_per_core(2, "127.0.0.1:0".parse().unwrap(), who_am_i).unwrap();
    a.shutdown();
    rt::block_on(a.wait()).unwrap();
}

/// Answers after an hour, unless a shutdown's grace cancels the call;
/// counts the calls that reached it, on any core.
#[derive(Clone, Default)]
struct Sleeper(std::sync::Arc<std::sync::atomic::AtomicU32>);

impl Sleeper {
    /// Waits until a call has reached the handler.
    async fn started(&self) {
        while self.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            rt::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
}

impl NamedService for Sleeper {
    const NAME: &'static str = "test.Sleeper";
}

impl Service for Sleeper {
    async fn call(&self, call: Call) -> Status {
        let started = self.0.clone();
        Grpc::new(ProstCodec::<Msg, Msg>::default())
            .unary(call, |_req| async move {
                started.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                rt::sleep(std::time::Duration::from_secs(3600)).await;
                Ok(Response::new(Msg::default()))
            })
            .await
    }
}

/// A factory of routers serving `sleeper`.
fn sleepers(sleeper: &Sleeper) -> impl Fn(Core) -> Router + Send + Sync + Clone + 'static {
    let sleeper = sleeper.clone();
    move |_core| Server::builder().add_service(sleeper.clone())
}

/// A call to the sleeper at `addr`, and how it ended.
async fn sleep_call(addr: std::net::SocketAddr) -> Status {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
        .unary(
            Request::new(Msg::default()),
            "/test.Sleeper/Sleep",
            ProstCodec::<Msg, Msg>::default(),
        )
        .await
        .unwrap_err()
}

const GRACE: std::time::Duration = std::time::Duration::from_millis(200);

/// Asserts a shutdown with `GRACE` took at least that long, and nowhere
/// near the hour its call would take (slack for a loaded machine).
fn about_the_grace(took: std::time::Duration) {
    assert!(took >= GRACE, "{took:?}");
    assert!(
        took < GRACE + std::time::Duration::from_secs(10),
        "{took:?}"
    );
}

/// `shutdown_with_grace` cancels the calls still running on started cores
/// once the grace passes, though the routers set no grace; only the first
/// shutdown counts.
#[test]
fn shutdown_with_grace_cancels_calls_on_started_cores() {
    rt::test(|| {
        with_cores(2, async {
            let sleeper = Sleeper::default();
            let server =
                PerCoreServer::start(2, "127.0.0.1:0".parse().unwrap(), sleepers(&sleeper))
                    .await
                    .unwrap();
            let call = rt::spawn(sleep_call(server.local_addr().unwrap()));
            sleeper.started().await;
            let start = rt::now();
            server.shutdown_with_grace(GRACE);
            // Too late to count.
            server.shutdown();
            server.shutdown_with_grace(std::time::Duration::from_secs(3600));
            server.wait().await.unwrap();
            about_the_grace(rt::now() - start);
            let status = call.await.unwrap();
            assert_eq!(status.code(), grpc_compio::Code::Cancelled, "{status:?}");
        })
    });
}

/// A plain `shutdown` keeps each router's `shutdown_grace`.
#[test]
fn shutdown_keeps_the_routers_grace() {
    rt::test(|| {
        with_cores(1, async {
            let sleeper = Sleeper::default();
            let serving = sleeper.clone();
            let server = PerCoreServer::start(1, "127.0.0.1:0".parse().unwrap(), move |_| {
                Server::builder()
                    .shutdown_grace(GRACE)
                    .add_service(serving.clone())
            })
            .await
            .unwrap();
            let call = rt::spawn(sleep_call(server.local_addr().unwrap()));
            sleeper.started().await;
            let start = rt::now();
            server.shutdown();
            server.wait().await.unwrap();
            about_the_grace(rt::now() - start);
            assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
        })
    });
}

#[test]
fn shutdown_with_grace_cancels_calls_on_threaded_cores() {
    let sleeper = Sleeper::default();
    let server = serve_per_core(2, "127.0.0.1:0".parse().unwrap(), sleepers(&sleeper)).unwrap();
    let addr = server.local_addr().unwrap();
    rt::block_on(async move {
        let call = rt::spawn(sleep_call(addr));
        sleeper.started().await;
        let start = rt::now();
        server.shutdown_with_grace(GRACE);
        server.wait().await.unwrap();
        about_the_grace(rt::now() - start);
        assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
    });
}

/// The same on listeners the application makes (`serve_per_core_with`).
#[test]
fn shutdown_with_grace_cancels_calls_on_custom_listeners() {
    use grpc_compio::server::{Listener, ListenerOptions, serve_per_core_with};
    let sleeper = Sleeper::default();
    let factory = sleepers(&sleeper);
    let (tx, rx) = std::sync::mpsc::channel();
    let tx = std::sync::Mutex::new(tx);
    let server = serve_per_core_with(1, move |core| {
        let router = factory(core);
        let tx = tx.lock().unwrap().clone();
        async move {
            let listener =
                Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new()).await?;
            tx.send(listener.local_addr()?).unwrap();
            Ok((router, listener))
        }
    })
    .unwrap();
    let addr = rx.recv().unwrap();
    rt::block_on(async move {
        let call = rt::spawn(sleep_call(addr));
        sleeper.started().await;
        let start = rt::now();
        server.shutdown_with_grace(GRACE);
        server.wait().await.unwrap();
        about_the_grace(rt::now() - start);
        assert_eq!(call.await.unwrap().code(), grpc_compio::Code::Cancelled);
    });
}
