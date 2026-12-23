//! HTTP CONNECT proxies (gRFC A1): calls through a small proxy written
//! here, with basic auth, refusals, TLS through the tunnel, and the proxy
//! taken from the environment. Runs on compio and under the deterministic
//! runtime.

use crate::common;

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::start;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, Proxy};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Answers with the number plus one.
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(call, |req| async move {
                Ok(Response::new(Num {
                    value: req.into_inner().value + 1,
                }))
            })
            .await
    }
}

async fn add_one(client: &Client<Channel>, value: i64) -> Result<i64, Status> {
    let reply = client
        .unary(
            Request::new(Num { value }),
            "/test.Svc/Add",
            Codec::default(),
        )
        .await?;
    Ok(reply.into_inner().value)
}

// --- The proxy ----------------------------------------------------------------

/// How the test proxy behaves.
#[derive(Clone, Default)]
struct Mode {
    /// The `Proxy-Authorization` it requires.
    auth: Option<&'static str>,
    /// Answer every CONNECT with this status instead of tunneling.
    refuse: Option<&'static str>,
    /// Send the `200` in two writes.
    split: bool,
}

/// A CONNECT proxy, and the request heads it got.
struct TestProxy {
    addr: SocketAddr,
    seen: Rc<RefCell<Vec<String>>>,
    _accepting: rt::JoinHandle<()>,
}

impl TestProxy {
    async fn start(mode: Mode) -> TestProxy {
        Self::start_at("127.0.0.1:0".parse().unwrap(), mode).await
    }

    async fn start_at(at: SocketAddr, mode: Mode) -> TestProxy {
        let listener = rt::TcpListener::bind(at).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Rc::new(RefCell::new(Vec::new()));
        let log = seen.clone();
        let accepting = rt::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                rt::spawn(tunnel(stream, mode.clone(), log.clone())).detach();
            }
        });
        TestProxy {
            addr,
            seen,
            _accepting: accepting,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The CONNECT lines it got.
    fn connects(&self) -> Vec<String> {
        self.seen
            .borrow()
            .iter()
            .map(|head| head.lines().next().unwrap_or_default().to_owned())
            .collect()
    }
}

async fn tunnel(mut client: rt::TcpStream, mode: Mode, seen: Rc<RefCell<Vec<String>>>) {
    let mut head = Vec::new();
    let mut buf = [0u8; 1024];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        match client.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&buf[..n]),
        }
    }
    let head = String::from_utf8(head).unwrap();
    seen.borrow_mut().push(head.clone());
    let mut lines = head.lines();
    let request = lines.next().unwrap();
    let target = request
        .strip_prefix("CONNECT ")
        .and_then(|r| r.strip_suffix(" HTTP/1.1"))
        .expect("a CONNECT request");
    let answer = |status: &str| format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
    if let Some(status) = mode.refuse {
        let _ = client.write_all(answer(status).as_bytes()).await;
        let _ = client.flush().await;
        return;
    }
    if let Some(want) = mode.auth {
        let got = lines.find_map(|l| l.strip_prefix("Proxy-Authorization: "));
        if got != Some(want) {
            let _ = client
                .write_all(answer("407 Proxy Authentication Required").as_bytes())
                .await;
            let _ = client.flush().await;
            return;
        }
    }
    let (host, port) = target.rsplit_once(':').unwrap();
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let addrs = rt::lookup_host(host, port.parse().unwrap()).await.unwrap();
    let mut server = None;
    for addr in addrs {
        if let Ok(s) = rt::TcpStream::connect(addr).await {
            server = Some(s);
            break;
        }
    }
    let Some(mut server) = server else {
        let _ = client.write_all(answer("502 Bad Gateway").as_bytes()).await;
        let _ = client.flush().await;
        return;
    };
    let ok: &[u8] = b"HTTP/1.1 200 Connection established\r\nVia: test\r\n\r\n";
    // In two pieces: the client must read until the head ends.
    let pieces = if mode.split {
        ok.split_at(20)
    } else {
        (ok, &ok[..0])
    };
    for piece in [pieces.0, pieces.1] {
        if client.write_all(piece).await.is_err() || client.flush().await.is_err() {
            return;
        }
        rt::sleep(Duration::from_millis(5)).await;
    }
    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
}

fn through(target: SocketAddr, proxy: Proxy) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{target}"))
        .unwrap()
        .proxy(proxy);
    Client::new(endpoint.connect_lazy())
}

// --- Tests ----------------------------------------------------------------------

#[test]
fn calls_go_through_the_tunnel() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let proxy = TestProxy::start(Mode::default()).await;
        let client = through(server.addr, Proxy::new(&proxy.url()).unwrap());
        for i in 0..10 {
            assert_eq!(add_one(&client, i).await.unwrap(), i + 1);
        }
        // One tunnel for every call, to the target's address.
        assert_eq!(
            proxy.connects(),
            [format!("CONNECT {} HTTP/1.1", server.addr)]
        );
        assert!(!proxy.seen.borrow()[0].contains("Proxy-Authorization"));
        client.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn a_tunnel_to_a_resolved_ipv6_address_names_it_in_brackets() {
    use grpc_compio::client::__internal::{ResolvedEndpoint, ResolverUpdate};
    use grpc_compio::client::lb::Policy;
    rt::test(|| async {
        // Skipped where the host has no IPv6 loopback.
        let Ok(listener) = Listener::bind("[::1]:0".parse().unwrap(), ListenerOptions::new()).await
        else {
            return;
        };
        let server = common::start_on(listener, Svc, Server::builder());
        let proxy = TestProxy::start(Mode::default()).await;
        // A resolved address (not the target's authority, which keeps its
        // brackets): the tunnel goes to the address, through the proxy its
        // endpoint names (gRFC A86).
        let channel = Channel::balance_with(
            Endpoint::from_static("http://localhost").proxy(None),
            OneUpdate(Some(ResolverUpdate::new([ResolvedEndpoint::new([
                server.addr
            ])
            .with_attribute(Proxy::from(proxy.addr))]))),
            Policy::PickFirst,
        );
        let client = Client::new(channel);
        assert_eq!(add_one(&client, 1).await.unwrap(), 2);
        // `[::1]:port`: the host of an authority, never a bare `::1:port`.
        assert_eq!(
            proxy.connects(),
            [format!("CONNECT [::1]:{} HTTP/1.1", server.addr.port())]
        );
        client.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn the_proxy_resolves_the_name() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let proxy = TestProxy::start(Mode::default()).await;
        let endpoint = Endpoint::from_shared(format!("http://localhost:{}", server.addr.port()))
            .unwrap()
            .proxy(Proxy::new(&proxy.url()).unwrap());
        let client = Client::new(endpoint.connect_lazy());
        assert_eq!(add_one(&client, 1).await.unwrap(), 2);
        assert_eq!(
            proxy.connects(),
            [format!("CONNECT localhost:{} HTTP/1.1", server.addr.port())]
        );
        client.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn basic_auth() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        // "user:pa ss" in base64.
        let mode = Mode {
            auth: Some("Basic dXNlcjpwYSBzcw=="),
            ..Mode::default()
        };
        let proxy = TestProxy::start(mode).await;
        let with = format!("http://user:pa%20ss@{}", proxy.addr);
        let client = through(server.addr, Proxy::new(&with).unwrap());
        assert_eq!(add_one(&client, 1).await.unwrap(), 2);
        client.inner().close();

        let client = through(
            server.addr,
            Proxy::new(&proxy.url())
                .unwrap()
                .basic_auth("user", "pa ss"),
        );
        assert_eq!(add_one(&client, 1).await.unwrap(), 2);
        client.inner().close();

        let client = through(server.addr, Proxy::new(&proxy.url()).unwrap());
        let err = add_one(&client, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("407"), "{}", err.message());
        client.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn a_refused_tunnel_fails_unavailable() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mode = Mode {
            refuse: Some("502 Bad Gateway"),
            ..Mode::default()
        };
        let proxy = TestProxy::start(mode).await;
        let client = through(server.addr, Proxy::new(&proxy.url()).unwrap());
        let err = add_one(&client, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(
            err.message().contains("502 Bad Gateway"),
            "{}",
            err.message()
        );
        client.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn an_unreachable_proxy_fails_unavailable() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        // Nothing listens there.
        let gone = TestProxy::start(Mode::default()).await;
        let url = gone.url();
        drop(gone);
        let client = through(server.addr, Proxy::new(&url).unwrap());
        let err = add_one(&client, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("proxy"), "{}", err.message());
        client.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn an_answer_in_pieces_is_read_whole() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mode = Mode {
            split: true,
            ..Mode::default()
        };
        let proxy = TestProxy::start(mode).await;
        let client = through(server.addr, Proxy::new(&proxy.url()).unwrap());
        for i in 0..3 {
            assert_eq!(add_one(&client, i).await.unwrap(), i + 1);
        }
        client.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn no_proxy_connects_directly() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let proxy = TestProxy::start(Mode::default()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .proxy(Proxy::new(&proxy.url()).unwrap())
            .proxy(None);
        let client = Client::new(endpoint.connect_lazy());
        assert_eq!(add_one(&client, 1).await.unwrap(), 2);
        assert!(proxy.connects().is_empty());
        client.inner().close();
        server.shutdown().await;
    });
}

/// Answers one resolution, then nothing.
struct OneUpdate(Option<grpc_compio::client::__internal::ResolverUpdate>);

impl grpc_compio::client::__internal::NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<grpc_compio::client::__internal::ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

/// gRFC A86: a resolved endpoint with a `Proxy` attribute is tunneled to its
/// own address through that proxy; the same address without one is a
/// separate, direct subchannel.
#[test]
fn an_endpoint_attribute_tunnels_its_subchannel() {
    use grpc_compio::client::__internal::{ResolvedEndpoint, ResolverUpdate};
    use grpc_compio::client::lb::Policy;
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let proxy = TestProxy::start(Mode::default()).await;
        let channel = Channel::balance_with(
            Endpoint::from_static("http://localhost").proxy(None),
            OneUpdate(Some(ResolverUpdate::new([
                ResolvedEndpoint::new([server.addr]).with_attribute(Proxy::from(proxy.addr)),
                ResolvedEndpoint::new([server.addr]),
            ]))),
            Policy::RoundRobin,
        );
        let client = Client::new(channel);
        for i in 0..10 {
            assert_eq!(add_one(&client, i).await.unwrap(), i + 1);
        }
        // Round robin used both: one tunnel, to the endpoint's address.
        assert_eq!(
            proxy.connects(),
            [format!("CONNECT {} HTTP/1.1", server.addr)]
        );
        client.inner().close();
        server.shutdown().await;
    });
}

// --- TLS through the tunnel -----------------------------------------------------

#[cfg(feature = "tls")]
#[test]
fn tls_runs_through_the_tunnel() {
    use grpc_compio::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};
    use rcgen::{
        BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair, PKCS_ED25519,
    };

    rt::test(|| async {
        let key = || KeyPair::generate_for(&PKCS_ED25519).unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(params, key()).unwrap();
        let leaf_key = key();
        let leaf = CertificateParams::new(vec!["localhost".to_owned()])
            .unwrap()
            .signed_by(&leaf_key, &ca)
            .unwrap();
        let identity = Identity::from_pem(leaf.pem(), leaf_key.serialize_pem());
        let server = start(
            Svc,
            Server::builder()
                .tls_config(ServerTlsConfig::new().identity(identity))
                .unwrap(),
        )
        .await;
        let proxy = TestProxy::start(Mode::default()).await;
        let endpoint = Endpoint::from_shared(format!("https://localhost:{}", server.addr.port()))
            .unwrap()
            .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca.pem())))
            .unwrap()
            .proxy(Proxy::new(&proxy.url()).unwrap());
        let client = Client::new(endpoint.connect_lazy());
        for i in 0..3 {
            assert_eq!(add_one(&client, i).await.unwrap(), i + 1);
        }
        // The proxy saw only the CONNECT; the rest was TLS for localhost.
        assert_eq!(
            proxy.connects(),
            [format!("CONNECT localhost:{} HTTP/1.1", server.addr.port())]
        );
        client.inner().close();
        server.shutdown().await;
    });
}

// --- The environment --------------------------------------------------------------

/// Runs this test binary again, running only `test` (an ignored one), with
/// `env` added and the proxy variables of this process removed: the
/// environment can't be changed safely inside a running test.
fn child(test: &str, env: &[(&str, String)]) -> std::process::Command {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child.args([
        "--ignored",
        "--exact",
        test,
        "--test-threads=1",
        "--nocapture",
    ]);
    for name in [
        "grpc_proxy",
        "GRPC_PROXY",
        "https_proxy",
        "HTTPS_PROXY",
        "http_proxy",
        "HTTP_PROXY",
        "no_grpc_proxy",
        "NO_GRPC_PROXY",
        "no_proxy",
        "NO_PROXY",
    ] {
        child.env_remove(name);
    }
    for (name, value) in env {
        child.env(name, value);
    }
    child
}

/// A proxy in a child process (`proxy_child`), which binds a port of its
/// own and says which, so no port changes hands between processes: a port
/// the parent picked and freed for it could be another test's by the time
/// the child bound it (#188).
struct ChildProxy {
    process: std::process::Child,
    lines: std::io::Lines<std::io::BufReader<std::process::ChildStdout>>,
    port: u16,
}

impl ChildProxy {
    fn start() -> ChildProxy {
        use std::io::BufRead;
        let mut process = child("proxy::proxy_child", &[])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = process.stdout.take().unwrap();
        let mut lines = std::io::BufReader::new(stdout).lines();
        let port = loop {
            let line = lines
                .next()
                .expect("the proxy child says its port")
                .unwrap();
            // libtest has printed "test proxy::proxy_child ... " on this line.
            if let Some((_, port)) = line.split_once("PORT ") {
                break port.parse().unwrap();
            }
        };
        ChildProxy {
            process,
            lines,
            port,
        }
    }

    /// Stops the proxy: how many CONNECTs it got.
    fn connects(mut self) -> usize {
        drop(self.process.stdin.take());
        let count = self
            .lines
            .find_map(|line| {
                line.unwrap()
                    .split_once("CONNECTS ")
                    .map(|(_, n)| n.to_owned())
            })
            .expect("the proxy child reports its CONNECTs");
        assert!(self.process.wait().unwrap().success());
        count.parse().unwrap()
    }
}

/// One call from a child process whose environment is `env` plus a proxy
/// variable `name` naming a proxy of its own: how many CONNECTs the proxy
/// got.
fn proxied_call(name: &str, env: &[(&str, String)]) -> usize {
    let proxy = ChildProxy::start();
    let mut env = env.to_vec();
    env.push((name, format!("http://127.0.0.1:{}", proxy.port)));
    let out = child("proxy::env_child", &env).output().unwrap();
    assert!(
        out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
        "child with {env:?} failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    proxy.connects()
}

#[test]
fn proxy_from_the_environment() {
    assert_eq!(proxied_call("grpc_proxy", &[]), 1);
    assert_eq!(proxied_call("https_proxy", &[]), 1);
    assert_eq!(proxied_call("HTTP_PROXY", &[]), 1);
    let excluded = [("no_proxy", "127.0.0.0/8".to_owned())];
    assert_eq!(proxied_call("grpc_proxy", &excluded), 0);
    let no_grpc = [("no_grpc_proxy", "127.0.0.1".to_owned())];
    assert_eq!(proxied_call("grpc_proxy", &no_grpc), 0);
}

/// Run by `proxy_from_the_environment` in a child process: one call, with
/// the proxy the environment names (or none).
#[test]
#[ignore = "run by proxy_from_the_environment"]
fn env_child() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        assert_eq!(add_one(&client, 1).await.unwrap(), 2);
        client.inner().close();
        server.shutdown().await;
        rt::sleep(Duration::from_millis(1)).await;
    });
}

/// Run by `proxy_from_the_environment` in a child process: a proxy on a
/// port of its own, which it prints (`PORT <n>`), until its stdin closes;
/// then how many CONNECTs it got (`CONNECTS <n>`).
#[test]
#[ignore = "run by proxy_from_the_environment"]
fn proxy_child() {
    use std::io::{Read, Write};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let stdin_closed = Arc::new(AtomicBool::new(false));
    let reader = std::thread::spawn({
        let stdin_closed = stdin_closed.clone();
        move || {
            let _ = std::io::stdin().read_to_end(&mut Vec::new());
            stdin_closed.store(true, Ordering::Release);
        }
    });
    rt::test(move || {
        let stdin_closed = stdin_closed.clone();
        async move {
            let proxy = TestProxy::start(Mode::default()).await;
            println!("PORT {}", proxy.addr.port());
            std::io::stdout().flush().unwrap();
            while !stdin_closed.load(Ordering::Acquire) {
                rt::sleep(Duration::from_millis(5)).await;
            }
            println!("CONNECTS {}", proxy.connects().len());
            std::io::stdout().flush().unwrap();
        }
    });
    reader.join().unwrap();
}
