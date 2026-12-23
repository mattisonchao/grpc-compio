//! `HttpServer::authenticate` on the wire: who gets in, how refusals are
//! answered, a check that waits, and one check shared by the gRPC and the
//! HTTP server of a slot. On compio.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use grpc_compio::server::{
    Authenticate, Call, HttpBody, HttpServer, RequestHead, Server, Service, Slot,
};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};
use http::{Request, Response};

use super::http_server::{Answer, exchange, start};
use super::slots::any;
use crate::common::{call, connect, framed, request};

const SOON: Duration = Duration::from_secs(5);

/// Who the check let in.
#[derive(Clone, Debug)]
struct Caller(String);

/// Lets in `authorization: token <name>`, after `delay`; refuses the rest
/// as the token says. Counts its checks. Cheap to clone, so one value
/// guards several servers.
#[derive(Clone)]
struct Tokens {
    delay: Duration,
    checked: Arc<AtomicUsize>,
}

impl Tokens {
    fn new(delay: Duration) -> Self {
        Tokens {
            delay,
            checked: Arc::default(),
        }
    }
}

impl Authenticate for Tokens {
    async fn authenticate(&self, request: &mut RequestHead<'_>) -> Result<(), Status> {
        self.checked.fetch_add(1, Ordering::SeqCst);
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
                    let challenge = r#"Basic realm="ops""#.parse().unwrap();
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

/// `GET path` with `authorization`, on a new connection.
async fn ask(addr: SocketAddr, path: &str, authorization: &str) -> Answer {
    let request = format!(
        "GET {path} HTTP/1.1\r\nhost: t\r\nauthorization: {authorization}\r\nconnection: close\r\n\r\n"
    );
    exchange(addr, &request).await
}

fn guarded(check: Tokens) -> HttpServer {
    HttpServer::builder()
        .authenticate(check)
        .add_service("/hello", greet)
        .add_service("/basic", greet)
}

#[test]
fn authenticate_lets_in_or_refuses_before_the_path_is_looked_up() {
    rt::test(|| async {
        let server = start(guarded(Tokens::new(Duration::ZERO))).await;
        let allowed = ask(server.addr, "/hello", "token ada").await;
        assert_eq!((allowed.status(), allowed.text()), (200, "hi ada"));
        // Refused before the lookup: no 404 for a path that isn't there.
        for path in ["/hello", "/nowhere"] {
            let refused = ask(server.addr, path, "none").await;
            assert_eq!(refused.status(), 401, "{refused:?}");
            assert_eq!(refused.header("www-authenticate"), Some("Bearer"));
            assert!(refused.body.is_empty());
        }
        let basic = ask(server.addr, "/basic", "none").await;
        assert_eq!(
            basic.header("www-authenticate"),
            Some(r#"Basic realm="ops""#)
        );
        for (authorization, code) in [("forbidden x", 403), ("later x", 503), ("broken x", 500)] {
            let refused = ask(server.addr, "/nowhere", authorization).await;
            assert_eq!(refused.status(), code, "{authorization}: {refused:?}");
            assert_eq!(refused.header("www-authenticate"), None);
        }
        let missing = ask(server.addr, "/nowhere", "token ada").await;
        assert_eq!(missing.status(), 404);
        server.shutdown().await;
    });
}

#[test]
fn a_slow_check_holds_up_its_request_alone() {
    rt::test(|| async {
        let delay = Duration::from_millis(200);
        let server = start(guarded(Tokens::new(delay))).await;
        let started = rt::now();
        let (a, b) = futures_util::join!(
            ask(server.addr, "/hello", "token a"),
            ask(server.addr, "/hello", "token b")
        );
        assert_eq!((a.text(), b.text()), ("hi a", "hi b"));
        // Checked side by side, on their own connections.
        let took = started.elapsed();
        assert!(took >= delay && took < delay * 2 - delay / 20, "{took:?}");
        server.shutdown().await;
    });
}

#[test]
fn authenticate_set_twice_is_a_config_error() {
    rt::test(|| async {
        let server = HttpServer::builder()
            .listen(any())
            .authenticate(Tokens::new(Duration::ZERO))
            .authenticate(Tokens::new(Duration::ZERO));
        match server.serve().await {
            Err(Error::Config(message)) => assert!(message.contains("set once"), "{message}"),
            other => panic!("expected a config error, got {other:?}"),
        }
    });
}

/// Greets the caller over gRPC, in the status message.
struct GrpcGreet;

impl Service for GrpcGreet {
    async fn call(&self, mut call: Call) -> Status {
        let caller = call.extensions_mut().get::<Caller>().cloned();
        Status::ok(format!("hi {}", caller.expect("a caller").0))
    }
}

/// One check guards the gRPC and the HTTP server of a slot: each lets in
/// the same caller and refuses the same others, and a slow check holds up
/// only its own request, on either.
#[test]
fn one_check_guards_grpc_and_http_on_a_slot() {
    rt::block_on(async {
        let check = Tokens::new(Duration::from_millis(200));
        let checked = check.checked.clone();
        let (grpc_check, http_check) = (check.clone(), check);
        let handle = Slot::new("control")
            .add_server(move |_slot| {
                Server::builder()
                    .listen(any())
                    .authenticate(grpc_check.clone())
                    .fallback(GrpcGreet)
            })
            .add_server(move |_slot| guarded(http_check.clone()).listen(any()))
            .serve();
        handle.ready().await.unwrap();
        let [grpc, http] = handle.local_addrs()[..] else {
            panic!("two ports: {:?}", handle.local_addrs());
        };
        let send = connect(grpc).await;
        let grpc_as = |authorization: &'static str| {
            let mut send = send.clone();
            async move {
                let head = request("/test.Greet/Hi", &[("authorization", authorization)]);
                call(&mut send, head, framed(b"")).await.status()
            }
        };
        let started = rt::now();
        let (grpc_in, http_in, grpc_out, http_out) = futures_util::join!(
            grpc_as("token ada"),
            ask(http, "/hello", "token ada"),
            grpc_as("forbidden x"),
            ask(http, "/hello", "forbidden x"),
        );
        let took = started.elapsed();
        assert_eq!((grpc_in.code(), grpc_in.message()), (Code::Ok, "hi ada"));
        assert_eq!((http_in.status(), http_in.text()), (200, "hi ada"));
        assert_eq!(grpc_out.code(), Code::PermissionDenied);
        assert_eq!(http_out.status(), 403);
        // Four slow checks at once, none waiting for another.
        assert_eq!(checked.load(Ordering::SeqCst), 4);
        assert!(took < Duration::from_millis(390), "{took:?}");
        let unknown = futures_util::join!(grpc_as("none"), ask(http, "/nowhere", "none"));
        assert_eq!(unknown.0.code(), Code::Unauthenticated);
        assert_eq!(unknown.1.status(), 401);
        drop(send);
        handle.shutdown();
        rt::timeout(SOON, handle)
            .await
            .expect("the slot ends")
            .unwrap();
    });
}
