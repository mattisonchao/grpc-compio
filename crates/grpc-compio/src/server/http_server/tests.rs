//! `HttpServer::authenticate` on the wire, with the placeholder check of
//! `auth.rs`. PLACEHOLDER(item B): these move to the integration tests,
//! beside a gRPC server sharing the check, once B's trait lands.

use std::net::SocketAddr;
use std::time::Duration;

use http::{Request, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::auth::{Authenticate, RequestHead};
use super::{HttpBody, HttpServer};
use crate::server::Listener;
use crate::server::listener::ListenerOptions;
use crate::server::shutdown::Shutdown;
use crate::transport::Error;
use crate::{Status, rt};

/// Who the check let in.
#[derive(Clone, Debug)]
struct Caller(String);

/// Lets in `authorization: token <name>` (after `delay`), refuses the
/// rest as the token says.
struct Tokens {
    delay: Duration,
}

impl Authenticate for Tokens {
    async fn authenticate(&self, request: &mut RequestHead<'_>) -> Result<(), Status> {
        rt::sleep(self.delay).await;
        let token = request
            .headers()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        match token.split_once(' ') {
            Some(("token", name)) => {
                request.extensions_mut().insert(Caller(name.to_owned()));
                Ok(())
            }
            Some(("forbidden", _)) => Err(Status::permission_denied("not you")),
            Some(("later", _)) => Err(Status::unavailable("busy")),
            Some(("broken", _)) => Err(Status::internal("oops")),
            _ => {
                let mut status = Status::unauthenticated("who are you");
                if request.path() == "/basic" {
                    let challenge = r#"Basic realm="ops""#.parse().expect("ascii");
                    status.metadata_mut().insert("www-authenticate", challenge);
                }
                Err(status)
            }
        }
    }
}

/// Greets the caller the check let in.
async fn greet(request: Request<HttpBody>) -> Response<HttpBody> {
    let caller = request.extensions().get::<Caller>().expect("a caller");
    Response::new(HttpBody::from(format!("hi {}", caller.0)))
}

/// One request with `authorization`, and the head of its answer.
async fn ask(addr: SocketAddr, path: &str, authorization: &str) -> String {
    let mut tcp = rt::TcpStream::connect(addr).await.expect("connects");
    let request = format!(
        "GET {path} HTTP/1.1\r\nhost: t\r\nauthorization: {authorization}\r\nconnection: close\r\n\r\n"
    );
    tcp.write_all(request.as_bytes()).await.expect("writes");
    tcp.flush().await.expect("flushes");
    let mut answer = Vec::new();
    let _ = rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut answer)).await;
    String::from_utf8(answer).expect("text")
}

async fn checked(delay: Duration, check: impl AsyncFn(SocketAddr)) {
    let listener = Listener::bind(
        "127.0.0.1:0".parse().expect("an address"),
        ListenerOptions::new(),
    )
    .await
    .expect("binds");
    let addr = listener.local_addr().expect("an address");
    let stop = Shutdown::default();
    let watch = stop.watch();
    let server = HttpServer::builder()
        .listener(listener)
        .authenticate(Tokens { delay })
        .add_service("/hello", greet)
        .add_service("/basic", greet);
    let serving = rt::spawn(server.serve_with_shutdown(async move {
        watch.until(std::future::pending::<()>()).await;
    }));
    check(addr).await;
    stop.fire();
    serving.await.expect("serving ends").expect("serves");
}

#[test]
fn authenticate_lets_in_or_refuses_before_the_path_is_looked_up() {
    rt::test(|| async {
        checked(Duration::ZERO, async |addr| {
            let allowed = ask(addr, "/hello", "token ada").await;
            assert!(allowed.starts_with("HTTP/1.1 200"), "{allowed}");
            assert!(allowed.ends_with("hi ada"), "{allowed}");
            // Refused before the lookup: no 404 for a path that isn't there.
            for path in ["/hello", "/nowhere"] {
                let refused = ask(addr, path, "none").await;
                assert!(refused.starts_with("HTTP/1.1 401"), "{refused}");
                assert!(
                    refused.contains("www-authenticate: Bearer\r\n"),
                    "{refused}"
                );
            }
            let basic = ask(addr, "/basic", "none").await;
            assert!(
                basic.contains(r#"www-authenticate: Basic realm="ops""#),
                "{basic}"
            );
            let cases = [
                ("forbidden x", "403"),
                ("later x", "503"),
                ("broken x", "500"),
            ];
            for (authorization, code) in cases {
                let refused = ask(addr, "/nowhere", authorization).await;
                assert!(
                    refused.starts_with(&format!("HTTP/1.1 {code}")),
                    "{refused}"
                );
            }
            let missing = ask(addr, "/nowhere", "token ada").await;
            assert!(missing.starts_with("HTTP/1.1 404"), "{missing}");
        })
        .await;
    });
}

#[test]
fn a_slow_check_holds_its_request_alone() {
    rt::test(|| async {
        checked(Duration::from_millis(200), async |addr| {
            let started = rt::now();
            let (a, b) = futures_util::join!(
                ask(addr, "/hello", "token a"),
                ask(addr, "/hello", "token b")
            );
            assert!(a.ends_with("hi a") && b.ends_with("hi b"), "{a}\n{b}");
            // Checked side by side, on their own connections.
            let took = started.elapsed();
            assert!(took < Duration::from_millis(390), "{took:?}");
        })
        .await;
    });
}

#[test]
fn authenticate_set_twice_is_a_config_error() {
    rt::test(|| async {
        let server = HttpServer::builder()
            .listen("127.0.0.1:0".parse().expect("an address"))
            .authenticate(Tokens {
                delay: Duration::ZERO,
            })
            .authenticate(Tokens {
                delay: Duration::ZERO,
            });
        match server.serve().await {
            Err(Error::Config(message)) => assert!(message.contains("set once"), "{message}"),
            other => panic!("expected a config error, got {other:?}"),
        }
    });
}
