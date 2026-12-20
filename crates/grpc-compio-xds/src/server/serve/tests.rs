//! The xDS server end to end, against the fake management server: serving
//! modes, filter chains, routes, RBAC, RDS, draining and TLS. Runs on
//! compio and on compio-sim.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::transport::{Certificate, ClientTlsConfig, Error};
use grpc_compio::{Code, Request, Response, Status, rt};

use super::*;
use crate::bootstrap::Bootstrap;
use crate::pb::envoy::config::listener::v3 as listener_pb;
use crate::pb::envoy::config::route::v3 as route_pb;
use crate::pb::envoy::extensions::filters::http::rbac::v3 as rbac_filter_pb;
use crate::pb::envoy::extensions::filters::network::http_connection_manager::v3 as hcm_pb;
use crate::resource::ResourceType;
use crate::resource::listener::tests::router;
use crate::resource::testutil::any;
use crate::server::listener::tests::{
    chain, hcm_inline, hcm_rds, rbac_filter, rbac_rules, route_config, serve_prefix,
    server_listener, server_listener_any, tls_socket,
};
use crate::testing::{DNE, Fake, Gate, GateMode, Store, WAIT};

const TEMPLATE: &str = "grpc/server?xds.resource.listening_address=%s";

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Any method: echoes, or with `Sleep` answers after `value` ms.
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let sleep = call.path() == "/test.Svc/Sleep";
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Num>| async move {
                let n = req.into_inner();
                if sleep {
                    rt::sleep(Duration::from_millis(n.value as u64)).await;
                }
                Ok(Response::new(n))
            })
            .await
    }
}

/// A running xDS server and what the test needs of it.
struct Running {
    addr: SocketAddr,
    name: String,
    statuses: Rc<RefCell<Vec<ServingStatus>>>,
    serving: rt::JoinHandle<Result<(), XdsServerError>>,
    stop: Rc<crate::testing::Queue<()>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.close();
        let _ = rt::timeout(WAIT, self.serving).await;
    }

    fn status(&self) -> Option<ServingStatus> {
        self.statuses.borrow().last().cloned()
    }

    async fn wait_for(&self, want: impl Fn(&ServingStatus) -> bool) {
        let until = rt::now() + WAIT;
        while !self.status().is_some_and(|s| want(&s)) {
            assert!(rt::now() < until, "status stuck at {:?}", self.status());
            rt::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn serving(&self) {
        self.wait_for(|s| *s == ServingStatus::Serving).await;
    }

    async fn not_serving(&self) {
        self.wait_for(|s| matches!(s, ServingStatus::NotServing(_)))
            .await;
    }
}

fn bootstrap(management: SocketAddr, providers: &str) -> Bootstrap {
    Bootstrap::from_json(&format!(
        r#"{{
            "xds_servers": [{{"server_uri": "{}", "channel_creds": [{{"type": "insecure"}}]}}],
            "node": {{"id": "server-node"}},
            "server_listener_resource_name_template": "{TEMPLATE}",
            "certificate_providers": {{ {providers} }}
        }}"#,
        management
    ))
    .unwrap()
}

async fn start(
    fake: &Fake,
    providers: &str,
    configure: impl FnOnce(XdsServer) -> XdsServer,
) -> Running {
    start_at(fake.addr(), providers, configure).await
}

/// A server whose management server is at `management`.
async fn start_at(
    management: SocketAddr,
    providers: &str,
    configure: impl FnOnce(XdsServer) -> XdsServer,
) -> Running {
    let client = XdsClient::builder(bootstrap(management, providers))
        .does_not_exist_timeout(DNE)
        .initial_reconnect_backoff(Duration::from_millis(50))
        .build();
    let statuses = Rc::new(RefCell::new(Vec::new()));
    let xds = configure(XdsServer::new(client).drain_grace(Duration::from_secs(5)))
        .on_serving_status({
            let statuses = statuses.clone();
            move |_, status| statuses.borrow_mut().push(status.clone())
        });
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let mut server = xds.configure(Server::builder());
    let router = server.add_service(Svc);
    let stop = Rc::new(crate::testing::Queue::<()>::default());
    let signal = {
        let stop = stop.clone();
        async move {
            poll_fn(|cx| stop.poll_pop(cx)).await;
        }
    };
    let serving = rt::spawn(xds.serve_with_listener(router, listener, signal));
    Running {
        addr,
        name: TEMPLATE.replace("%s", &addr.to_string()),
        statuses,
        serving,
        stop,
    }
}

fn channel(addr: SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy()
}

async fn call(channel: &Channel, method: &str) -> Result<i64, Status> {
    Client::new(channel.clone())
        .unary(Request::new(Num { value: 7 }), method, Codec::default())
        .await
        .map(|r| r.into_inner().value)
}

async fn code(channel: &Channel, method: &str) -> Code {
    match call(channel, method).await {
        Ok(_) => Code::Ok,
        Err(status) => status.code(),
    }
}

/// Calls on new connections until `method` answers `want`.
async fn until_code(addr: SocketAddr, method: &str, want: Code) {
    let until = rt::now() + WAIT;
    loop {
        let got = code(&channel(addr), method).await;
        if got == want {
            return;
        }
        assert!(rt::now() < until, "{method}: {got:?}, want {want:?}");
        rt::sleep(Duration::from_millis(20)).await;
    }
}

/// A listener for `addr` serving every path with inline routes.
fn simple(addr: SocketAddr) -> listener_pb::Listener {
    listener_with(addr, vec![router()])
}

fn listener_with(
    addr: SocketAddr,
    filters: Vec<
        crate::pb::envoy::extensions::filters::network::http_connection_manager::v3::HttpFilter,
    >,
) -> listener_pb::Listener {
    server_listener(
        "unused",
        &addr.ip().to_string(),
        u32::from(addr.port()),
        vec![],
        Some(chain(
            "default",
            None,
            &hcm_inline(route_config("rc", vec![serve_prefix("/")]), filters),
        )),
    )
}

fn set_listener(store: &Store, name: &str, mut l: listener_pb::Listener) {
    l.name = name.to_owned();
    store.set(ResourceType::Listener, name, server_listener_any(&l));
}

#[test]
fn not_serving_until_the_listener_arrives() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        // No listener: the server refuses connections.
        server.not_serving().await;
        assert_eq!(
            code(&channel(server.addr), "/test.Svc/Get").await,
            Code::Unavailable
        );
        set_listener(&store, &server.name, simple(server.addr));
        server.serving().await;
        assert_eq!(
            call(&channel(server.addr), "/test.Svc/Get").await.unwrap(),
            7
        );
        server.shutdown().await;
        fake.shutdown().await;
    });
}

#[test]
fn a_missing_listener_or_another_address_stops_serving() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        set_listener(&store, &server.name, simple(server.addr));
        server.serving().await;
        let open = channel(server.addr);
        assert_eq!(call(&open, "/test.Svc/Get").await.unwrap(), 7);
        store.remove(ResourceType::Listener, &server.name);
        server.not_serving().await;
        until_code(server.addr, "/test.Svc/Get", Code::Unavailable).await;
        // Back, then for another port.
        set_listener(&store, &server.name, simple(server.addr));
        server.serving().await;
        let mut elsewhere = server.addr;
        elsewhere.set_port(server.addr.port().wrapping_add(1).max(1));
        set_listener(&store, &server.name, simple(elsewhere));
        server
            .wait_for(|s| matches!(s, ServingStatus::NotServing(why) if why.contains("is for")))
            .await;
        until_code(server.addr, "/test.Svc/Get", Code::Unavailable).await;
        server.shutdown().await;
        fake.shutdown().await;
    });
}

#[test]
fn only_non_forwarding_routes_serve() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        let mut forward = serve_prefix("/test.Svc/Forward");
        forward.action = Some(route_pb::route::Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(route_pb::route_action::ClusterSpecifier::Cluster(
                "c".into(),
            )),
            ..Default::default()
        }));
        let routes = route_config("rc", vec![forward, serve_prefix("/test.Svc/Get")]);
        let l = server_listener(
            "x",
            "127.0.0.1",
            u32::from(server.addr.port()),
            vec![],
            Some(chain("default", None, &hcm_inline(routes, vec![router()]))),
        );
        set_listener(&store, &server.name, l);
        server.serving().await;
        let c = channel(server.addr);
        assert_eq!(code(&c, "/test.Svc/Get").await, Code::Ok);
        assert_eq!(code(&c, "/test.Svc/Forward").await, Code::Unavailable);
        assert_eq!(code(&c, "/test.Svc/Other").await, Code::Unavailable);
        server.shutdown().await;
        fake.shutdown().await;
    });
}

#[test]
fn rbac_filters_and_their_route_overrides() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        // The filter denies Secret everywhere; the /test.Svc/Open route
        // overrides it to allow only Open itself.
        let mut open = serve_prefix("/test.Svc/Open");
        open.typed_per_filter_config.insert(
            "authz".into(),
            any(
                crate::server::rbac::RBAC_PER_ROUTE_TYPE,
                &rbac_filter_pb::RbacPerRoute {
                    rbac: Some(rbac_filter_pb::Rbac {
                        rules: Some(rbac_rules(false, &["/test.Svc/OpenSesame"])),
                        ..Default::default()
                    }),
                },
            ),
        );
        let routes = route_config("rc", vec![open, serve_prefix("/")]);
        let l = server_listener(
            "x",
            "127.0.0.1",
            u32::from(server.addr.port()),
            vec![],
            Some(chain(
                "default",
                None,
                &hcm_inline(
                    routes,
                    vec![rbac_filter("authz", true, &["/test.Svc/Secret"]), router()],
                ),
            )),
        );
        set_listener(&store, &server.name, l);
        server.serving().await;
        let c = channel(server.addr);
        assert_eq!(code(&c, "/test.Svc/Get").await, Code::Ok);
        assert_eq!(code(&c, "/test.Svc/Secret").await, Code::PermissionDenied);
        assert_eq!(code(&c, "/test.Svc/OpenSesame").await, Code::Ok);
        assert_eq!(code(&c, "/test.Svc/OpenDoor").await, Code::PermissionDenied);
        server.shutdown().await;
        fake.shutdown().await;
    });
}

#[test]
fn routes_from_rds_apply_to_open_connections() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        let l = server_listener(
            "x",
            "127.0.0.1",
            u32::from(server.addr.port()),
            vec![],
            Some(chain("default", None, &hcm_rds("routes", vec![router()]))),
        );
        set_listener(&store, &server.name, l);
        let rds = |prefix: &str| {
            any(
                "envoy.config.route.v3.RouteConfiguration",
                &route_config("routes", vec![serve_prefix(prefix)]),
            )
        };
        store.set(
            ResourceType::RouteConfiguration,
            "routes",
            rds("/test.Svc/A"),
        );
        server.serving().await;
        let c = channel(server.addr);
        assert_eq!(code(&c, "/test.Svc/A").await, Code::Ok);
        assert_eq!(code(&c, "/test.Svc/B").await, Code::Unavailable);
        store.set(
            ResourceType::RouteConfiguration,
            "routes",
            rds("/test.Svc/B"),
        );
        let until = rt::now() + WAIT;
        while code(&c, "/test.Svc/B").await != Code::Ok {
            assert!(rt::now() < until, "the new routes never applied");
            rt::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(code(&c, "/test.Svc/A").await, Code::Unavailable);
        // Routes that never arrive: once the client gives up on them, the
        // server serves, and their calls fail.
        let l = server_listener(
            "x",
            "127.0.0.1",
            u32::from(server.addr.port()),
            vec![],
            Some(chain("default", None, &hcm_rds("absent", vec![router()]))),
        );
        set_listener(&store, &server.name, l);
        until_code(server.addr, "/test.Svc/B", Code::Unavailable).await;
        assert_eq!(server.status(), Some(ServingStatus::Serving));
        server.shutdown().await;
        fake.shutdown().await;
    });
}

#[test]
fn a_new_listener_drains_the_old_connections() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        set_listener(&store, &server.name, simple(server.addr));
        server.serving().await;
        let old = channel(server.addr);
        assert_eq!(code(&old, "/test.Svc/Get").await, Code::Ok);
        let slow = {
            let old = old.clone();
            rt::spawn(async move {
                Client::new(old)
                    .unary(
                        Request::new(Num { value: 300 }),
                        "/test.Svc/Sleep",
                        Codec::default(),
                    )
                    .await
                    .map(|r| r.into_inner().value)
            })
        };
        rt::sleep(Duration::from_millis(50)).await;
        // The new listener denies Get.
        set_listener(
            &store,
            &server.name,
            listener_with(
                server.addr,
                vec![rbac_filter("authz", true, &["/test.Svc/Get"]), router()],
            ),
        );
        until_code(server.addr, "/test.Svc/Get", Code::PermissionDenied).await;
        // The call in flight on the old connection finishes.
        assert_eq!(slow.await.unwrap().unwrap(), 300);
        assert_eq!(server.status(), Some(ServingStatus::Serving));
        server.shutdown().await;
        fake.shutdown().await;
    });
}

#[test]
fn chains_are_picked_by_the_connection() {
    use listener_pb::filter_chain_match::ConnectionSourceType;
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        let routes = || route_config("rc", vec![serve_prefix("/")]);
        // Local peers get the chain that denies Get; others the default.
        let local = chain(
            "local",
            Some(listener_pb::FilterChainMatch {
                source_type: ConnectionSourceType::SameIpOrLoopback as i32,
                ..Default::default()
            }),
            &hcm_inline(
                routes(),
                vec![rbac_filter("authz", true, &["/test.Svc/Get"]), router()],
            ),
        );
        let external = chain(
            "external",
            Some(listener_pb::FilterChainMatch {
                source_type: ConnectionSourceType::External as i32,
                ..Default::default()
            }),
            &hcm_inline(routes(), vec![router()]),
        );
        let l = server_listener(
            "x",
            "127.0.0.1",
            u32::from(server.addr.port()),
            vec![local, external],
            None,
        );
        set_listener(&store, &server.name, l);
        server.serving().await;
        let c = channel(server.addr);
        assert_eq!(code(&c, "/test.Svc/Get").await, Code::PermissionDenied);
        assert_eq!(code(&c, "/test.Svc/Put").await, Code::Ok);
        // Without the local chain or a default, no chain matches: refused.
        let l = server_listener(
            "x",
            "127.0.0.1",
            u32::from(server.addr.port()),
            vec![chain(
                "external",
                Some(listener_pb::FilterChainMatch {
                    source_type: ConnectionSourceType::External as i32,
                    ..Default::default()
                }),
                &hcm_inline(routes(), vec![router()]),
            )],
            None,
        );
        set_listener(&store, &server.name, l);
        until_code(server.addr, "/test.Svc/Put", Code::Unavailable).await;
        server.shutdown().await;
        fake.shutdown().await;
    });
}

// --- TLS from xDS credentials (gRFC A29) --------------------------------------

/// A CA and a server certificate it signed, written to files.
#[derive(Clone)]
struct Files {
    ca: String,
    /// A client certificate and key the CA signed.
    client: (String, String),
    dir: std::path::PathBuf,
}

fn files(test: &str) -> Files {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
    let key = || KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "xds test CA");
    let ca = CertifiedIssuer::self_signed(params, key()).unwrap();
    let leaf_key = key();
    let leaf = CertificateParams::new(vec!["127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(&leaf_key, &ca)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "grpc-compio-xds-server-{}-{test}",
        std::process::id()
    ));
    grpc_compio::rt::on_the_real_disk(|| std::fs::create_dir_all(&dir)).unwrap();
    grpc_compio::rt::on_the_real_disk(|| std::fs::write(dir.join("cert.pem"), leaf.pem())).unwrap();
    grpc_compio::rt::on_the_real_disk(|| {
        std::fs::write(dir.join("key.pem"), leaf_key.serialize_pem())
    })
    .unwrap();
    grpc_compio::rt::on_the_real_disk(|| std::fs::write(dir.join("ca.pem"), ca.pem())).unwrap();
    let client_key = key();
    let client = CertificateParams::new(vec!["client".to_owned()])
        .unwrap()
        .signed_by(&client_key, &ca)
        .unwrap();
    Files {
        ca: ca.pem(),
        client: (client.pem(), client_key.serialize_pem()),
        dir,
    }
}

impl Files {
    fn providers(&self) -> String {
        let p = |f: &str| self.dir.join(f).display().to_string();
        format!(
            r#""certs": {{"plugin_name": "file_watcher", "config": {{"certificate_file": "{}", "private_key_file": "{}", "ca_certificate_file": "{}", "refresh_interval": "60s"}}}}"#,
            p("cert.pem"),
            p("key.pem"),
            p("ca.pem")
        )
    }
}

#[test]
fn chains_take_tls_from_xds_credentials() {
    let files = files("tls");
    rt::test(|| {
        let providers = files.providers();
        let ca = files.ca.clone();
        async move {
            let store = Rc::new(Store::default());
            let fake = Fake::serving(store.clone()).await;
            let server = start(&fake, &providers, |x| x.xds_credentials(true)).await;
            let mut secure = chain(
                "secure",
                None,
                &hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()]),
            );
            secure.transport_socket = Some(tls_socket(Some("certs"), None, false));
            let l = server_listener(
                "x",
                "127.0.0.1",
                u32::from(server.addr.port()),
                vec![],
                Some(secure),
            );
            set_listener(&store, &server.name, l);
            server.serving().await;
            let tls = Endpoint::from_shared(format!("https://{}", server.addr))
                .unwrap()
                .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&ca)))
                .unwrap()
                .connect_lazy();
            assert_eq!(call(&tls, "/test.Svc/Get").await.unwrap(), 7);
            // Plaintext is refused by the TLS chain.
            assert_eq!(
                code(&channel(server.addr), "/test.Svc/Get").await,
                Code::Unavailable
            );
            server.shutdown().await;
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_dir_all(&files.dir));
}

#[test]
fn without_xds_credentials_chains_use_the_fallback() {
    let files = files("fallback");
    rt::test(|| {
        let providers = files.providers();
        async move {
            let store = Rc::new(Store::default());
            let fake = Fake::serving(store.clone()).await;
            let server = start(&fake, &providers, |x| x).await;
            let mut secure = chain(
                "secure",
                None,
                &hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()]),
            );
            secure.transport_socket = Some(tls_socket(Some("certs"), None, false));
            let l = server_listener(
                "x",
                "127.0.0.1",
                u32::from(server.addr.port()),
                vec![],
                Some(secure),
            );
            set_listener(&store, &server.name, l);
            server.serving().await;
            assert_eq!(
                call(&channel(server.addr), "/test.Svc/Get").await.unwrap(),
                7
            );
            server.shutdown().await;
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_dir_all(&files.dir));
}

#[test]
fn no_template_no_server() {
    rt::test(|| async {
        let bootstrap = Bootstrap::from_json(
            r#"{"xds_servers": [{"server_uri": "127.0.0.1:1", "channel_creds": [{"type": "insecure"}]}], "node": {"id": "n"}}"#,
        )
        .unwrap();
        let xds = XdsServer::new(XdsClient::new(bootstrap));
        let mut server = xds.configure(Server::builder());
        let router = server.add_service(Svc);
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let err = xds
            .serve_with_listener(router, listener, std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, XdsServerError::NoListenerTemplate), "{err}");
        let _: Option<Error> = None;
    });
}

/// A TLS chain on the server under test, with these TLS settings.
fn tls_listener(
    server: &Running,
    socket: crate::pb::envoy::config::core::v3::TransportSocket,
) -> listener_pb::Listener {
    let mut secure = chain(
        "secure",
        None,
        &hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()]),
    );
    secure.transport_socket = Some(socket);
    server_listener(
        "x",
        "127.0.0.1",
        u32::from(server.addr.port()),
        vec![],
        Some(secure),
    )
}

fn tls_channel(addr: SocketAddr, files: &Files, with_cert: bool) -> Channel {
    let mut tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&files.ca));
    if with_cert {
        tls = tls.identity(grpc_compio::transport::Identity::from_pem(
            &files.client.0,
            &files.client.1,
        ));
    }
    Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect_lazy()
}

/// `require_client_certificate`: clients without a certificate the
/// chain's CA signed are refused.
#[test]
fn a_chain_can_require_client_certificates() {
    let files = files("mtls");
    rt::test(|| {
        let files = files.clone();
        async move {
            let store = Rc::new(Store::default());
            let fake = Fake::serving(store.clone()).await;
            let server = start(&fake, &files.providers(), |x| x.xds_credentials(true)).await;
            set_listener(
                &store,
                &server.name,
                tls_listener(&server, tls_socket(Some("certs"), Some("certs"), true)),
            );
            server.serving().await;
            assert_eq!(
                call(&tls_channel(server.addr, &files, true), "/test.Svc/Get")
                    .await
                    .unwrap(),
                7
            );
            assert_eq!(
                code(&tls_channel(server.addr, &files, false), "/test.Svc/Get").await,
                Code::Unavailable
            );
            // Not required: both are served.
            set_listener(
                &store,
                &server.name,
                tls_listener(&server, tls_socket(Some("certs"), Some("certs"), false)),
            );
            let until = rt::now() + WAIT;
            while code(&tls_channel(server.addr, &files, false), "/test.Svc/Get").await != Code::Ok
            {
                assert!(
                    rt::now() < until,
                    "the optional client certificate never applied"
                );
                rt::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(
                code(&tls_channel(server.addr, &files, true), "/test.Svc/Get").await,
                Code::Ok
            );
            server.shutdown().await;
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_dir_all(&files.dir));
}

/// A chain whose certificates can't be loaded closes its connections
/// (gRFC A29: errors never fall back to plaintext); the server still
/// serves.
#[test]
fn a_chain_whose_certificates_cannot_load_refuses_connections() {
    let files = files("broken");
    rt::test(|| {
        let files = files.clone();
        async move {
            let store = Rc::new(Store::default());
            let fake = Fake::serving(store.clone()).await;
            let providers = format!(
                r#"{}, "gone": {{"plugin_name": "file_watcher", "config": {{"certificate_file": "/no/such/cert.pem", "private_key_file": "/no/such/key.pem"}}}}"#,
                files.providers()
            );
            let server = start(&fake, &providers, |x| x.xds_credentials(true)).await;
            set_listener(
                &store,
                &server.name,
                tls_listener(&server, tls_socket(Some("gone"), None, false)),
            );
            server.serving().await;
            assert_eq!(
                code(&channel(server.addr), "/test.Svc/Get").await,
                Code::Unavailable
            );
            assert_eq!(
                code(&tls_channel(server.addr, &files, false), "/test.Svc/Get").await,
                Code::Unavailable
            );
            assert_eq!(server.status(), Some(ServingStatus::Serving));
            server.shutdown().await;
            fake.shutdown().await;
        }
    });
    let _ = grpc_compio::rt::on_the_real_disk(|| std::fs::remove_dir_all(&files.dir));
}

#[test]
fn listener_names_bracket_ipv6() {
    assert_eq!(
        listener_name(TEMPLATE, "0.0.0.0:50051".parse().unwrap()),
        "grpc/server?xds.resource.listening_address=0.0.0.0:50051"
    );
    assert_eq!(
        listener_name(TEMPLATE, "[::]:50051".parse().unwrap()),
        "grpc/server?xds.resource.listening_address=[::]:50051"
    );
    // Every %s, and a template without one is the name.
    assert_eq!(
        listener_name("%s/%s", "1.2.3.4:5".parse().unwrap()),
        "1.2.3.4:5/1.2.3.4:5"
    );
    assert_eq!(
        listener_name("fixed", "1.2.3.4:5".parse().unwrap()),
        "fixed"
    );
}

// gRFC A57: losing the management server is not a reason to stop serving.
// A server with a listener keeps serving with it while every stream to the
// management server fails, for longer than the does-not-exist timeout; a
// server that never got one does not serve, and says why.
#[test]
fn serving_continues_while_the_management_server_is_unreachable() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let gate = Gate::start(fake.addr(), GateMode::Pass).await;
        let server = start_at(gate.addr(), "", |x| x).await;
        set_listener(&store, &server.name, simple(server.addr));
        server.serving().await;

        gate.set(GateMode::Refuse);
        gate.cut();
        rt::sleep(5 * DNE).await;
        assert_eq!(server.status(), Some(ServingStatus::Serving));
        assert_eq!(
            call(&channel(server.addr), "/test.Svc/Get").await.unwrap(),
            7
        );

        let cold = start_at(gate.addr(), "", |x| x).await;
        cold.wait_for(
            |s| matches!(s, ServingStatus::NotServing(why) if why.contains("xDS stream failed")),
        )
        .await;
        assert_eq!(
            code(&channel(cold.addr), "/test.Svc/Get").await,
            Code::Unavailable
        );

        drop(gate);
        cold.shutdown().await;
        server.shutdown().await;
        fake.shutdown().await;
    });
}

/// Inline routes serving every path.
fn serve_all() -> hcm_pb::HttpConnectionManager {
    hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()])
}

/// A server listener for `addr`, validated, with only `chains`.
fn validated(
    addr: SocketAddr,
    chains: Vec<listener_pb::FilterChain>,
    default: Option<listener_pb::FilterChain>,
) -> ServerListener {
    let l = server_listener(
        "l",
        &addr.ip().to_string(),
        u32::from(addr.port()),
        chains,
        default,
    );
    crate::server::listener::validate(l, &Default::default()).unwrap()
}

/// Connections handed over by a pipe, with or without their addresses: no
/// chain matches a connection the server knows no address of, so it is
/// refused; and none matches when no chain takes the peer and there is no
/// default chain.
#[test]
fn connections_no_chain_takes_are_refused() {
    use grpc_compio::client::DialTarget;
    use grpc_compio::server::Accepted;
    use listener_pb::filter_chain_match::ConnectionSourceType;
    rt::test(|| async {
        let local: SocketAddr = "127.0.0.1:443".parse().unwrap();
        let peer: SocketAddr = "127.0.0.1:5000".parse().unwrap();
        // The management server is never asked: the listener is published
        // directly.
        let xds = XdsServer::new(XdsClient::new(bootstrap(
            "127.0.0.1:1".parse().unwrap(),
            "",
        )));
        let inner = xds.inner.clone();
        inner.publish(Some(&validated(
            local,
            vec![],
            Some(chain("d", None, &serve_all())),
        )));
        let mut server = xds.configure(Server::builder());
        let routed = server.add_service(Svc);
        let (listener, acceptor) = Listener::external();
        let stop = Rc::new(crate::testing::Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let serving = rt::spawn(routed.serve_with_listener(listener, signal));
        let pipe = |addresses: bool| {
            let acceptor = acceptor.clone();
            Endpoint::from_static("http://pipe.test").connect_with_connector_lazy(
                move |_: DialTarget| {
                    let acceptor = acceptor.clone();
                    async move {
                        let (client, server) = tokio::io::duplex(64 * 1024);
                        let mut accepted = Accepted::new(server);
                        if addresses {
                            accepted = accepted.with_local_addr(local).with_remote_addr(peer);
                        }
                        acceptor
                            .hand_over(accepted)
                            .map_err(|_| std::io::Error::other("the server is gone"))?;
                        Ok(client)
                    }
                },
            )
        };
        assert_eq!(code(&pipe(false), "/test.Svc/Get").await, Code::Unavailable);
        assert_eq!(code(&pipe(true), "/test.Svc/Get").await, Code::Ok);
        // Only external peers have a chain now, and there is no default.
        inner.publish(Some(&validated(
            local,
            vec![chain(
                "external",
                Some(listener_pb::FilterChainMatch {
                    source_type: ConnectionSourceType::External as i32,
                    ..Default::default()
                }),
                &serve_all(),
            )],
            None,
        )));
        assert_eq!(code(&pipe(true), "/test.Svc/Get").await, Code::Unavailable);
        stop.close();
        let _ = rt::timeout(WAIT, serving).await;
    });
}

/// The server's `Debug` says whether it serves.
#[test]
fn debug_says_whether_it_serves() {
    rt::test(|| async {
        let xds = XdsServer::new(XdsClient::new(bootstrap(
            "127.0.0.1:1".parse().unwrap(),
            "",
        )));
        assert!(format!("{xds:?}").contains("serving: false"), "{xds:?}");
        let local: SocketAddr = "127.0.0.1:443".parse().unwrap();
        xds.inner.publish(Some(&validated(
            local,
            vec![],
            Some(chain("d", None, &serve_all())),
        )));
        assert!(format!("{xds:?}").contains("serving: true"), "{xds:?}");
        xds.inner.publish(None);
        assert!(format!("{xds:?}").contains("serving: false"), "{xds:?}");
    });
}

/// Without a status callback, serving changes are only logged.
#[test]
fn without_a_callback_statuses_are_logged() {
    rt::test(|| async {
        let xds = XdsServer::new(XdsClient::new(bootstrap(
            "127.0.0.1:1".parse().unwrap(),
            "",
        )));
        xds.inner.status("l", &ServingStatus::Serving);
        xds.inner
            .status("l", &ServingStatus::NotServing("no listener".into()));
        assert!(xds.inner.active.borrow().is_none());
    });
}

/// Routes the client rejects: before any valid ones, the server serves and
/// fails their calls; after, it keeps the routes it had.
#[test]
fn rejected_routes_keep_the_last_good_ones() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        let fake = Fake::serving(store.clone()).await;
        let server = start(&fake, "", |x| x).await;
        let l = server_listener(
            "x",
            "127.0.0.1",
            u32::from(server.addr.port()),
            vec![],
            Some(chain("default", None, &hcm_rds("routes", vec![router()]))),
        );
        let rds = |route: route_pb::Route| {
            any(
                "envoy.config.route.v3.RouteConfiguration",
                &route_config("routes", vec![route]),
            )
        };
        // A route with no action is invalid.
        let mut invalid = serve_prefix("/");
        invalid.action = None;
        store.set(
            ResourceType::RouteConfiguration,
            "routes",
            rds(invalid.clone()),
        );
        set_listener(&store, &server.name, l);
        server.serving().await;
        let c = channel(server.addr);
        let status = call(&c, "/test.Svc/A").await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(status.message().contains("no action"), "{status:?}");
        store.set(
            ResourceType::RouteConfiguration,
            "routes",
            rds(serve_prefix("/")),
        );
        until_code(server.addr, "/test.Svc/A", Code::Ok).await;
        // Rejected again: the good routes stay.
        store.set(ResourceType::RouteConfiguration, "routes", rds(invalid));
        rt::sleep(Duration::from_millis(200)).await;
        assert_eq!(code(&c, "/test.Svc/A").await, Code::Ok);
        assert_eq!(server.status(), Some(ServingStatus::Serving));
        server.shutdown().await;
        fake.shutdown().await;
    });
}

/// A listener with no TCP address can't be an xDS server's.
#[test]
fn an_xds_server_needs_a_tcp_listener() {
    rt::test(|| async {
        let xds = XdsServer::new(XdsClient::new(bootstrap(
            "127.0.0.1:1".parse().unwrap(),
            "",
        )));
        let mut server = xds.configure(Server::builder());
        let routed = server.add_service(Svc);
        let (listener, _acceptor) = Listener::external();
        let err = xds
            .serve_with_listener(routed, listener, std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, XdsServerError::NotTcp(_)), "{err}");
    });
}
