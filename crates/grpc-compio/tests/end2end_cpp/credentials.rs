//! Credentials end to end: the security level servers report, local
//! credentials, and call credentials. Runs on compio and under the
//! deterministic runtime.

mod common;

use std::cell::Cell;
use std::path::PathBuf;

use common::Trigger;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{AuthType, SecurityLevel};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{Error, Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    /// How the connection is secured, as `<auth type>/<security level>`.
    #[prost(string, tag = "1")]
    auth: String,
    /// The `authorization` metadata the call carried.
    #[prost(string, repeated, tag = "2")]
    authorization: Vec<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

type Codec = ProstCodec<Empty, Reply>;

fn describe(auth: Option<grpc_compio::credentials::AuthInfo>) -> String {
    let Some(auth) = auth else {
        return "none".to_owned();
    };
    let kind = match auth.auth_type() {
        AuthType::Insecure => "insecure",
        AuthType::Tls => "tls",
        AuthType::Local => "local",
    };
    let level = match auth.security_level() {
        SecurityLevel::NoSecurity => "none",
        SecurityLevel::IntegrityOnly => "integrity",
        SecurityLevel::PrivacyAndIntegrity => "privacy",
    };
    format!("{kind}/{level}")
}

/// Answers how the call's connection is secured and what credentials it
/// carried.
#[derive(Clone, Default)]
struct Whoami;

impl NamedService for Whoami {
    const NAME: &'static str = "test.Whoami";
}

impl Service for Whoami {
    async fn call(&self, call: Call) -> Status {
        let from_call = describe(call.auth_info());
        Grpc::new(ProstCodec::<Reply, Empty>::default())
            .unary(call, |req: Request<Empty>| async move {
                let auth = describe(req.auth_info());
                assert_eq!(auth, from_call, "the call and the request agree");
                let authorization = req
                    .metadata()
                    .get_all("authorization")
                    .iter()
                    .map(|v| v.to_str().unwrap().to_owned())
                    .collect();
                Ok(Response::new(Reply {
                    auth,
                    authorization,
                }))
            })
            .await
    }
}

struct Running {
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }
}

fn serve(listener: Listener, mut server: Server) -> Running {
    let stop = Trigger::default();
    let router = server.add_service(Whoami);
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running { stop, serving }
}

async fn whoami(channel: Channel) -> Result<Reply, Status> {
    Client::new(channel)
        .unary(Request::new(Empty {}), "/test.Whoami/Get", Codec::default())
        .await
        .map(Response::into_inner)
}

#[cfg(unix)]
fn socket_path() -> PathBuf {
    thread_local! {
        static NEXT: Cell<u32> = const { Cell::new(0) };
    }
    let n = NEXT.with(|n| n.replace(n.get() + 1));
    let thread = format!("{:?}", std::thread::current().id());
    let thread: String = thread.chars().filter(char::is_ascii_digit).collect();
    std::env::temp_dir().join(format!(
        "grpc-compio-creds-{}-{thread}-{n}.sock",
        std::process::id()
    ))
}

async fn loopback() -> (Listener, Endpoint) {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    (listener, endpoint)
}

// --- Security level and local credentials on the server ----------------------

#[test]
fn plaintext_is_reported_insecure() {
    rt::test(|| async {
        let (listener, endpoint) = loopback().await;
        let server = serve(listener, Server::builder());
        let reply = whoami(endpoint.connect_lazy()).await.unwrap();
        assert_eq!(reply.auth, "insecure/none");
        server.shutdown().await;
    });
}

#[test]
fn local_credentials_over_loopback_tcp_have_no_security() {
    rt::test(|| async {
        let (listener, endpoint) = loopback().await;
        let server = serve(listener, Server::builder().local_credentials());
        let reply = whoami(endpoint.connect_lazy()).await.unwrap();
        assert_eq!(reply.auth, "local/none");
        server.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn local_credentials_over_a_unix_socket_are_private() {
    rt::test(|| async {
        let path = socket_path();
        let server = serve(
            Listener::bind_unix(&path).await.unwrap(),
            Server::builder().local_credentials(),
        );
        let endpoint = Endpoint::from_shared(format!("unix:{}", path.display())).unwrap();
        let reply = whoami(endpoint.connect_lazy()).await.unwrap();
        assert_eq!(reply.auth, "local/privacy");
        server.shutdown().await;
    });
}

#[test]
fn local_credentials_in_process_are_private() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener, Server::builder().local_credentials());
        let reply = whoami(endpoint.connect_lazy()).await.unwrap();
        assert_eq!(reply.auth, "local/privacy");
        server.shutdown().await;
    });
}

/// A server with local credentials closes connections from other machines.
#[cfg(grpc_compio_sim)]
#[test]
fn local_credentials_refuse_a_remote_peer() {
    use grpc_compio::rt::sim;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;

    const SERVER: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    const CLIENT: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));
    rt::test(|| async {
        let addr = SocketAddr::new(SERVER, 50051);
        sim::spawn_on_host(SERVER, async move {
            let listener = Listener::bind(addr, ListenerOptions::new()).await.unwrap();
            let mut server = Server::builder().local_credentials();
            let _ = server
                .add_service(Whoami)
                .serve_with_listener(listener, std::future::pending())
                .await;
        })
        .detach();
        rt::sleep(Duration::from_millis(1)).await;
        let refused = sim::spawn_on_host(CLIENT, async move {
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            whoami(endpoint.connect_lazy()).await.unwrap_err()
        })
        .await
        .unwrap();
        assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    });
}
