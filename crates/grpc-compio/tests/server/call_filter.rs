//! The server-wide call filter: a server accepts or refuses each new call
//! from its head alone, before a call task starts, it is handed to another
//! core, or any of its body is read. The observer sees refused calls start
//! and end, as every call the server answers.

use crate::common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::common::placements::{HashPlacement, shard_router};
use bytes::Bytes;
use common::script::{path, script};
use common::{call, connect, framed, read_answer, request, start};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{Core, Route};
use grpc_compio::server::Server;
use grpc_compio::server::{Admission, Call, CallFilter, IncomingCall, IncomingConnection};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Status, rt};

/// How often each stage ran.
#[derive(Clone, Default)]
struct Counts {
    filter: Arc<AtomicUsize>,
    key: Arc<AtomicUsize>,
    observed: Arc<AtomicUsize>,
    handled: Arc<AtomicUsize>,
}

impl Counts {
    fn get(&self) -> [usize; 4] {
        [&self.filter, &self.key, &self.observed, &self.handled].map(|c| c.load(Ordering::SeqCst))
    }
}

struct Observer(Counts);

struct Span;

impl CallObserver for Observer {
    type Span = Span;
    fn on_start(&self, _call: &CallInfo<'_>) -> Span {
        self.0.observed.fetch_add(1, Ordering::SeqCst);
        Span
    }
}

impl CallSpan for Span {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

/// Refuses calls without an `x-tenant` header, with `PERMISSION_DENIED`.
fn tenant_filter(counts: &Counts) -> impl CallFilter {
    let filter = counts.filter.clone();
    move |call: &IncomingCall<'_>| {
        filter.fetch_add(1, Ordering::SeqCst);
        if call.metadata().contains_key("x-tenant") {
            Ok(())
        } else {
            Err(Status::permission_denied("no tenant"))
        }
    }
}

/// A handler that counts its calls and echoes the request.
fn echo(counts: &Counts) -> common::script::Script {
    let handled = counts.handled.clone();
    script(move |mut call: Call| {
        let handled = handled.clone();
        async move {
            handled.fetch_add(1, Ordering::SeqCst);
            match call.requests.message().await {
                Ok(Some(message)) => {
                    let _ = call.responses.send_message(message).await;
                    Status::ok("")
                }
                Ok(None) => Status::ok(""),
                Err(status) => status,
            }
        }
    })
}

#[test]
fn refused_call_never_starts() {
    rt::test(|| async {
        let counts = Counts::default();
        let server = Server::builder()
            .observer(Observer(counts.clone()))
            .call_filter(tenant_filter(&counts));
        let server = common::start(echo(&counts), server).await;
        let mut h2 = connect(server.addr).await;

        let refused = call(&mut h2, request(&path("Echo"), &[]), framed(b"hi")).await;
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(refused.status().message(), "no tenant");
        // One header block: Trailers-Only.
        assert!(refused.trailers.is_none());
        assert!(refused.data.is_empty());
        assert_eq!(counts.get(), [1, 0, 1, 0]);

        let accepted = call(
            &mut h2,
            request(&path("Echo"), &[("x-tenant", "a")]),
            framed(b"hi"),
        )
        .await;
        assert_eq!(accepted.code(), Code::Ok);
        assert_eq!(accepted.messages(), vec![Bytes::from_static(b"hi")]);
        assert_eq!(counts.get(), [2, 0, 2, 1]);
        server.shutdown().await;
    });
}

#[test]
fn refused_before_the_body_is_read() {
    rt::test(|| async {
        let counts = Counts::default();
        let server = Server::builder().call_filter(tenant_filter(&counts));
        let server = start(echo(&counts), server).await;
        let mut h2 = connect(server.addr).await;

        // The head alone, the body never sent: a call that started would
        // wait for its message; a refused one is answered at once.
        let mut send = h2.clone().ready().await.unwrap();
        let (response, _body) = send
            .send_request(request(&path("Echo"), &[]), false)
            .unwrap();
        let answer = rt::timeout(Duration::from_secs(5), read_answer(response))
            .await
            .expect("the refusal came without the body");
        assert_eq!(answer.code(), Code::PermissionDenied);

        // A body larger than the stream's flow-control window: the refusal
        // does not wait for it to be read.
        let big = framed(&vec![7; 256 * 1024]);
        let refused = call(&mut h2, request(&path("Echo"), &[]), big).await;
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(counts.get()[3], 0);
        server.shutdown().await;
    });
}

#[test]
fn refused_before_the_hand_off() {
    rt::test(|| async {
        let counts = Counts::default();
        // Two cores, but only core 0 serves: a call owned by core 1 would
        // wait in its inbox. The filter refuses it on core 0 instead.
        let core = Core::group(2).next().unwrap();
        let placement = HashPlacement::new(2);
        let owned_by_1 = placement.key_on(1);
        let key = counts.key.clone();
        let server = Server::builder()
            .observer(Observer(counts.clone()))
            .core(&core)
            .route_by(placement, move |path: &str, metadata: &MetadataMap| {
                key.fetch_add(1, Ordering::SeqCst);
                shard_router(path, metadata)
            })
            .call_filter(tenant_filter(&counts));
        let server = start(echo(&counts), server).await;
        let mut h2 = connect(server.addr).await;

        let shard = owned_by_1.to_string();
        let refused = rt::timeout(
            Duration::from_secs(5),
            call(
                &mut h2,
                request(&path("Echo"), &[("shard-id", &shard)]),
                framed(b"hi"),
            ),
        )
        .await
        .expect("refused without waiting for core 1");
        assert_eq!(refused.code(), Code::PermissionDenied);
        // Neither routed nor run: the observer saw it on core 0, and the
        // answer names no owner core.
        assert!(refused.headers.get("compio-owner-core").is_none());
        assert_eq!(counts.get(), [1, 0, 1, 0]);
        server.shutdown().await;
    });
}

/// What a refused call costs: one call of the filter, the observer's start
/// and end, and one response head. Many refused calls start no call task
/// and no routing, and leave the connection as usable as before.
#[test]
fn refused_calls_cost_one_filter_call_each() {
    rt::test(|| async {
        let counts = Counts::default();
        let core = Core::group(1).next().unwrap();
        let key = counts.key.clone();
        let server = Server::builder()
            .observer(Observer(counts.clone()))
            .core(&core)
            .route_by(
                HashPlacement::new(1),
                move |_path: &str, _metadata: &MetadataMap| {
                    key.fetch_add(1, Ordering::SeqCst);
                    Route::Here
                },
            )
            .call_filter(tenant_filter(&counts));
        let server = start(echo(&counts), server).await;
        let h2 = connect(server.addr).await;

        const CALLS: usize = 200;
        let mut answers = Vec::new();
        for _ in 0..CALLS {
            let mut send = h2.clone().ready().await.unwrap();
            let (response, _body) = send
                .send_request(request(&path("Echo"), &[]), false)
                .unwrap();
            answers.push(rt::spawn(read_answer(response)));
        }
        for answer in answers {
            assert_eq!(answer.await.unwrap().code(), Code::PermissionDenied);
        }
        assert_eq!(counts.get(), [CALLS, 0, CALLS, 0]);

        let mut h2 = h2;
        let accepted = call(
            &mut h2,
            request(&path("Echo"), &[("x-tenant", "a")]),
            framed(b"ok"),
        )
        .await;
        assert_eq!(accepted.code(), Code::Ok);
        assert_eq!(counts.get(), [CALLS + 1, 1, CALLS + 1, 1]);
        server.shutdown().await;
    });
}

#[test]
fn the_filter_sees_the_path_and_metadata() {
    rt::test(|| async {
        let counts = Counts::default();
        let server = Server::builder().call_filter(|call: &IncomingCall<'_>| {
            if call.path().ends_with("/Forbidden") {
                return Err(Status::unimplemented("not here"));
            }
            match call.metadata().get("x-quota").map(|v| v.to_str().unwrap()) {
                Some("over") => Err(Status::resource_exhausted("over quota")),
                _ => Ok(()),
            }
        });
        let server = start(echo(&counts), server).await;
        let mut h2 = connect(server.addr).await;
        let forbidden = call(&mut h2, request(&path("Forbidden"), &[]), framed(b"")).await;
        assert_eq!(forbidden.code(), Code::Unimplemented);
        let over = call(
            &mut h2,
            request(&path("Echo"), &[("x-quota", "over")]),
            framed(b""),
        )
        .await;
        assert_eq!(over.code(), Code::ResourceExhausted);
        assert_eq!(over.status().message(), "over quota");
        let fine = call(&mut h2, request(&path("Echo"), &[]), framed(b"x")).await;
        assert_eq!(fine.code(), Code::Ok);
        assert_eq!(counts.get()[3], 1);
        server.shutdown().await;
    });
}

/// A connection's own filter runs first: a call it refuses never reaches
/// the server's.
#[test]
fn the_connection_filter_runs_first() {
    rt::test(|| async {
        let counts = Counts::default();
        let connection: std::rc::Rc<dyn CallFilter> = std::rc::Rc::new(
            |call: &IncomingCall<'_>| match call.metadata().get("x-conn") {
                Some(_) => Err(Status::unavailable("refused by the connection")),
                None => Ok(()),
            },
        );
        let server = Server::builder()
            .connection_gate(move |_: &IncomingConnection| {
                Admission::serve().call_filter(connection.clone())
            })
            .call_filter(tenant_filter(&counts));
        let server = start(echo(&counts), server).await;
        let mut h2 = connect(server.addr).await;

        let by_connection = call(
            &mut h2,
            request(&path("Echo"), &[("x-conn", "1"), ("x-tenant", "a")]),
            framed(b""),
        )
        .await;
        assert_eq!(by_connection.code(), Code::Unavailable);
        assert_eq!(counts.get(), [0, 0, 0, 0]);

        let by_server = call(&mut h2, request(&path("Echo"), &[]), framed(b"")).await;
        assert_eq!(by_server.code(), Code::PermissionDenied);
        assert_eq!(counts.get(), [1, 0, 0, 0]);
        server.shutdown().await;
    });
}
