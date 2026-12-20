//! Credentials end to end: the security level servers report, local
//! credentials, and call credentials. Runs on compio and on
//! compio-sim.

use crate::common;

use std::cell::Cell;
use std::path::PathBuf;

use common::Trigger;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{AuthType, SecurityLevel};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::transport::Error;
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
        AuthType::Alts => "alts",
        other => panic!("unexpected auth type: {other:?}"),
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
        let server = serve(listener, Server::builder().local_credentials(true));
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
            Server::builder().local_credentials(true),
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
        let server = serve(listener, Server::builder().local_credentials(true));
        let reply = whoami(endpoint.connect_lazy()).await.unwrap();
        assert_eq!(reply.auth, "local/privacy");
        server.shutdown().await;
    });
}

/// A server with local credentials closes connections from other machines
/// (compio-sim: the server and the client each on a machine of its own).
#[cfg(compio_sim)]
#[test]
fn local_credentials_refuse_a_remote_peer() {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::time::Duration;

    rt::test(|| async {
        let any = SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 50051);
        let server = crate::common::on_host("server", async move {
            let listener = Listener::bind(any, ListenerOptions::new()).await.unwrap();
            let mut server = Server::builder().local_credentials(true);
            let _ = server
                .add_service(Whoami)
                .serve_with_listener(listener, std::future::pending())
                .await;
        });
        rt::sleep(Duration::from_millis(1)).await;
        let addr = SocketAddr::new(server.ip(), 50051);
        let refused = crate::common::on_host("client", async move {
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            whoami(endpoint.connect_lazy()).await.unwrap_err()
        })
        .join()
        .await;
        assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    });
}

// --- Call credentials ---------------------------------------------------------

use grpc_compio::credentials::{BearerToken, CallCredentials, ChannelCredentials, RequestInfo};
use grpc_compio::metadata::MetadataMap;

/// Adds `authorization: Describe <service url> <method>`.
#[derive(Clone)]
struct Describe;

impl CallCredentials for Describe {
    async fn metadata(&self, info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        rt::yield_now().await;
        let mut metadata = MetadataMap::new();
        let value = format!("Describe {} {}", info.service_url(), info.method_name());
        metadata.insert("authorization", value.parse().unwrap());
        Ok(metadata)
    }

    fn requires_transport_security(&self) -> bool {
        false
    }
}

/// Fails every call with `code`.
#[derive(Clone)]
struct Failing(Code);

impl CallCredentials for Failing {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        Err(Status::new(self.0, "token service down"))
    }
}

/// Never answers.
#[derive(Clone)]
struct Stuck;

impl CallCredentials for Stuck {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        std::future::pending().await
    }
}

#[test]
fn bearer_tokens_are_not_sent_over_plaintext() {
    rt::test(|| async {
        let (listener, endpoint) = loopback().await;
        let server = serve(listener, Server::builder());
        let endpoint = endpoint.call_credentials(BearerToken::new("secret").unwrap());
        let err = whoami(endpoint.connect_lazy()).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
        assert!(err.message().contains("insecure"), "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn bearer_tokens_go_over_plaintext_when_allowed() {
    rt::test(|| async {
        let (listener, endpoint) = loopback().await;
        let server = serve(listener, Server::builder());
        let token = BearerToken::new("secret").unwrap().allow_insecure(true);
        let channel = endpoint.call_credentials(token).connect_lazy();
        for _ in 0..3 {
            let reply = whoami(channel.clone()).await.unwrap();
            assert_eq!(reply.authorization, ["Bearer secret"]);
        }
        server.shutdown().await;
    });
}

#[test]
fn local_credentials_over_loopback_tcp_do_not_carry_secure_tokens() {
    rt::test(|| async {
        let (listener, endpoint) = loopback().await;
        let server = serve(listener, Server::builder().local_credentials(true));
        let credentials =
            ChannelCredentials::local().call_credentials(BearerToken::new("secret").unwrap());
        let endpoint = endpoint.credentials(credentials).unwrap();
        let err = whoami(endpoint.connect_lazy()).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
        server.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn local_credentials_over_a_unix_socket_carry_secure_tokens() {
    rt::test(|| async {
        let path = socket_path();
        let server = serve(
            Listener::bind_unix(&path).await.unwrap(),
            Server::builder().local_credentials(true),
        );
        let credentials = ChannelCredentials::local()
            .call_credentials(BearerToken::new("secret").unwrap())
            .call_credentials(Describe);
        let endpoint = Endpoint::from_shared(format!("unix:{}", path.display()))
            .unwrap()
            .credentials(credentials)
            .unwrap();
        let reply = whoami(endpoint.connect_lazy()).await.unwrap();
        assert_eq!(reply.auth, "local/privacy");
        assert_eq!(
            reply.authorization,
            [
                "Bearer secret",
                "Describe https://localhost/test.Whoami Get"
            ]
        );
        server.shutdown().await;
    });
}

#[test]
fn local_credentials_in_process_carry_secure_tokens() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener, Server::builder());
        let endpoint = endpoint
            .credentials(ChannelCredentials::local())
            .unwrap()
            .call_credentials(BearerToken::new("t").unwrap());
        let reply = whoami(endpoint.connect_lazy()).await.unwrap();
        assert_eq!(reply.authorization, ["Bearer t"]);
        server.shutdown().await;
    });
}

#[test]
fn local_credentials_dial_no_remote_address() {
    rt::test(|| async {
        let endpoint = Endpoint::from_static("http://192.0.2.1:50051")
            .credentials(ChannelCredentials::local())
            .unwrap();
        let err = whoami(endpoint.connect_lazy()).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert!(err.message().contains("local credentials"), "{err:?}");
    });
}

#[test]
fn plugin_credentials_see_the_service_url() {
    rt::test(|| async {
        let (listener, endpoint) = loopback().await;
        let addr = listener.local_addr().unwrap();
        let server = serve(listener, Server::builder());
        let channel = endpoint.call_credentials(Describe).connect_lazy();
        let reply = whoami(channel).await.unwrap();
        assert_eq!(
            reply.authorization,
            [format!("Describe https://{addr}/test.Whoami Get")]
        );
        server.shutdown().await;
    });
}

/// A call with an authority of its own (`Request::set_authority`) gets
/// call credentials for that authority: its service URL, the token
/// audience, names the host the call goes to, as gRPC builds it from the
/// call's `:authority`. Port 443 is left out, as for the channel's.
#[test]
fn a_per_call_authority_is_in_the_service_url() {
    rt::test(|| async {
        let (listener, endpoint) = loopback().await;
        let server = serve(listener, Server::builder());
        let client = Client::new(endpoint.call_credentials(Describe).connect_lazy());
        for (authority, url) in [
            (
                "tenant-a.example.com",
                "https://tenant-a.example.com/test.Whoami",
            ),
            (
                "tenant-b.example.com:443",
                "https://tenant-b.example.com/test.Whoami",
            ),
            (
                "tenant-c.example.com:8443",
                "https://tenant-c.example.com:8443/test.Whoami",
            ),
        ] {
            let mut request = Request::new(Empty {});
            request.set_authority(authority.parse().unwrap());
            let reply = client
                .unary(request, "/test.Whoami/Get", Codec::default())
                .await
                .unwrap()
                .into_inner();
            assert_eq!(reply.authorization, [format!("Describe {url} Get")]);
        }
        server.shutdown().await;
    });
}

#[test]
fn failing_credentials_fail_the_call() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener, Server::builder());
        let local = endpoint.credentials(ChannelCredentials::local()).unwrap();
        let err = whoami(
            local
                .clone()
                .call_credentials(Failing(Code::Unavailable))
                .connect_lazy(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(err.message(), "token service down");
        // A code reserved for servers becomes Internal (gRFC A54).
        let err = whoami(
            local
                .call_credentials(Failing(Code::NotFound))
                .connect_lazy(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::Internal);
        server.shutdown().await;
    });
}

#[test]
fn stuck_credentials_end_at_the_deadline() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener, Server::builder());
        let channel = endpoint
            .credentials(ChannelCredentials::local().call_credentials(Stuck))
            .unwrap()
            .connect_lazy();
        let mut request = Request::new(Empty {});
        request.set_timeout(std::time::Duration::from_millis(200));
        let err = Client::new(channel)
            .unary(request, "/test.Whoami/Get", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded, "{err:?}");
        server.shutdown().await;
    });
}

/// Numbers the calls of one channel: per-core state, not `Send`.
struct Counter(std::rc::Rc<Cell<u32>>);

impl CallCredentials for Counter {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        self.0.set(self.0.get() + 1);
        let mut metadata = MetadataMap::new();
        let value = format!("Call {}", self.0.get());
        metadata.insert("authorization", value.parse().unwrap());
        Ok(metadata)
    }
}

#[test]
fn each_channel_makes_its_own_credentials() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener, Server::builder());
        let endpoint = endpoint
            .credentials(ChannelCredentials::local())
            .unwrap()
            .call_credentials_with(|| Counter(Default::default()));
        let first = endpoint.connect_lazy();
        let second = endpoint.connect_lazy();
        let calls = [&first, &first, &second, &first];
        let mut seen = Vec::new();
        for channel in calls {
            seen.push(
                whoami(channel.clone())
                    .await
                    .unwrap()
                    .authorization
                    .remove(0),
            );
        }
        assert_eq!(seen, ["Call 1", "Call 2", "Call 1", "Call 3"]);
        server.shutdown().await;
    });
}

#[test]
fn endpoints_with_call_credentials_stay_send() {
    fn send<T: Send>(_: T) {}
    send(
        Endpoint::from_static("http://localhost")
            .call_credentials(BearerToken::new("t").unwrap())
            .call_credentials_with(|| Counter(Default::default())),
    );
}

// --- Per-call credentials -----------------------------------------------------

use grpc_compio::client::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
use grpc_compio::credentials::PerCallCredentials;

/// A call to `channel` carrying `credentials` of its own.
async fn whoami_with(
    channel: Channel,
    credentials: impl CallCredentials + Send + Sync,
) -> Result<Reply, Status> {
    let mut request = Request::new(Empty {});
    request.set_call_credentials(credentials);
    Client::new(channel)
        .unary(request, "/test.Whoami/Get", Codec::default())
        .await
        .map(Response::into_inner)
}

/// A plaintext loopback server and an endpoint to it.
async fn plaintext() -> (Running, Endpoint) {
    let (listener, endpoint) = loopback().await;
    (serve(listener, Server::builder()), endpoint)
}

#[test]
fn per_call_credentials_come_after_the_channels() {
    rt::test(|| async {
        let (server, endpoint) = plaintext().await;
        let token = BearerToken::new("channel").unwrap().allow_insecure(true);
        let channel = endpoint.call_credentials(token).connect_lazy();
        let reply = whoami_with(channel.clone(), Describe).await.unwrap();
        assert_eq!(reply.authorization.len(), 2, "{reply:?}");
        assert_eq!(reply.authorization[0], "Bearer channel");
        assert!(
            reply.authorization[1].starts_with("Describe https://")
                && reply.authorization[1].ends_with("/test.Whoami Get"),
            "{reply:?}"
        );
        // Only that call carried them.
        let reply = whoami(channel).await.unwrap();
        assert_eq!(reply.authorization, ["Bearer channel"]);
        server.shutdown().await;
    });
}

#[test]
fn setting_per_call_credentials_again_replaces_them() {
    rt::test(|| async {
        let (server, endpoint) = plaintext().await;
        let mut request = Request::new(Empty {});
        request.set_call_credentials(Failing(Code::Unavailable));
        request.set_call_credentials(BearerToken::new("second").unwrap().allow_insecure(true));
        let reply = Client::new(endpoint.connect_lazy())
            .unary(request, "/test.Whoami/Get", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.authorization, ["Bearer second"]);
        server.shutdown().await;
    });
}

#[test]
fn composed_per_call_credentials_are_all_sent_in_order() {
    rt::test(|| async {
        let (server, endpoint) = plaintext().await;
        let mut both = PerCallCredentials::new(BearerToken::new("a").unwrap().allow_insecure(true));
        both.push(BearerToken::new("b").unwrap().allow_insecure(true));
        let mut request = Request::new(Empty {});
        request.extensions_mut().insert(both);
        let reply = Client::new(endpoint.connect_lazy())
            .unary(request, "/test.Whoami/Get", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.authorization, ["Bearer a", "Bearer b"]);
        server.shutdown().await;
    });
}

#[test]
fn secure_per_call_credentials_are_not_sent_over_plaintext() {
    rt::test(|| async {
        let (server, endpoint) = plaintext().await;
        let err = whoami_with(endpoint.connect_lazy(), BearerToken::new("x").unwrap())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn failing_per_call_credentials_fail_the_call() {
    rt::test(|| async {
        let (server, endpoint) = plaintext().await;
        let channel = endpoint.connect_lazy();
        for (returned, expected) in [
            (Code::Unavailable, Code::Unavailable),
            (Code::NotFound, Code::Internal),
        ] {
            #[derive(Clone)]
            struct Plain(Code);
            impl CallCredentials for Plain {
                async fn metadata(&self, _: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
                    Err(Status::new(self.0, "no"))
                }
                fn requires_transport_security(&self) -> bool {
                    false
                }
            }
            let err = whoami_with(channel.clone(), Plain(returned))
                .await
                .unwrap_err();
            assert_eq!(err.code(), expected, "{returned:?}");
        }
        server.shutdown().await;
    });
}

#[test]
fn stuck_per_call_credentials_end_at_the_deadline() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener, Server::builder().local_credentials(true));
        let endpoint = endpoint.credentials(ChannelCredentials::local()).unwrap();
        let mut request = Request::new(Empty {});
        request.set_call_credentials(Stuck);
        request.set_timeout(std::time::Duration::from_millis(200));
        let err = Client::new(endpoint.connect_lazy())
            .unary(request, "/test.Whoami/Get", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded, "{err:?}");
        server.shutdown().await;
    });
}

/// A route filter that gives each call `token` as its per-call
/// credentials: replacing the application's, or pushed onto them.
struct WithToken {
    token: &'static str,
    push: bool,
}

struct WithTokenCall(&'static str, bool);

impl RouteFilter for WithToken {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(WithTokenCall(self.token, self.push))
    }
}

impl RouteFilterCall for WithTokenCall {
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
        let token = BearerToken::new(self.0).unwrap().allow_insecure(true);
        match request.extensions.get_mut::<PerCallCredentials>() {
            Some(credentials) if self.1 => credentials.push(token),
            _ => {
                request.extensions.insert(PerCallCredentials::new(token));
            }
        }
        FilterStart::proceed()
    }
}

struct Filtered(std::rc::Rc<dyn RouteFilter>);

impl ConfigSelector for Filtered {
    fn select(&self, _path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        let mut config = CallConfig::default();
        config.filters = vec![self.0.clone()];
        Ok(config)
    }
}

#[test]
fn a_route_filters_per_call_credentials_are_sent() {
    rt::test(|| async {
        let (server, endpoint) = plaintext().await;
        let app = || BearerToken::new("app").unwrap().allow_insecure(true);
        for (push, expected) in [
            (false, &["Bearer filter"][..]),
            (true, &["Bearer app", "Bearer filter"][..]),
        ] {
            let channel = Channel::from_endpoint(endpoint.clone());
            channel.set_config_selector(Filtered(std::rc::Rc::new(WithToken {
                token: "filter",
                push,
            })));
            // Without the application's own, the filter's alone.
            let reply = whoami(channel.clone()).await.unwrap();
            assert_eq!(reply.authorization, ["Bearer filter"]);
            let reply = whoami_with(channel, app()).await.unwrap();
            assert_eq!(reply.authorization, expected, "push: {push}");
        }
        server.shutdown().await;
    });
}

#[test]
fn requests_with_per_call_credentials_stay_send() {
    fn send<T: Send>(_: T) {}
    let mut request = Request::new(());
    request.set_call_credentials(Describe);
    send(request);
}

#[test]
fn per_call_credentials_on_a_channel_without_endpoints_fail_the_call() {
    rt::test(|| async {
        let channel = Channel::balance_list(Vec::<Endpoint>::new());
        let err = whoami_with(channel, Describe).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    });
}
