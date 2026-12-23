//! Routing by the request message across a bridge: the message read at one
//! end crosses with the call, and the far end's router sees it at once; or
//! the far end's router asks for it and reads it there.

use std::net::SocketAddr;
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::{Route, RouteKey, RouteRequest};
use grpc_compio::server::{Call, Grpc, NamedService, Server, ServerBridge, Service, SlotsHandle};
use grpc_compio::{Code, Request, Response, Status, rt};
use prost::Message;

use crate::common::placements::HashPlacement;
use crate::common::{on_slots, stop_slots};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(int64, tag = "1")]
    value: i64,
    /// Who answered: `end/slot`.
    #[prost(string, tag = "2")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Echoes the message, naming who answered.
struct Echo {
    who: String,
}

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        let who = self.who.clone();
        Grpc::new(Codec::default())
            .unary(call, move |req: Request<Msg>| async move {
                Ok(Response::new(Msg {
                    text: who,
                    ..req.into_inner()
                }))
            })
            .await
    }
}

/// The value of the call's first message, once read.
fn value(req: &RouteRequest<'_>) -> Option<i64> {
    Msg::decode(req.message()?).ok().map(|m| m.value)
}

/// The data end: odd values cross the bridge, the rest run here by key.
/// `read` says whether it reads the message, or sends every call across
/// unread.
fn data_router(read: bool) -> impl Fn(&RouteRequest<'_>) -> Route + Clone + 'static {
    move |req: &RouteRequest<'_>| {
        if !read {
            return Route::Bridge;
        }
        match value(req) {
            None => Route::ReadMessage,
            Some(v) if v % 2 == 1 => Route::Bridge,
            Some(v) => Route::Key(RouteKey::from(v as u64)),
        }
    }
}

/// The control end routes by the message's value, reading it if it must.
fn control_router(req: &RouteRequest<'_>) -> Route {
    match value(req) {
        None => Route::ReadMessage,
        Some(v) => Route::Key(RouteKey::from(v as u64)),
    }
}

/// Both ends of one bridge, two slots each.
async fn ends(read: bool) -> (SocketAddr, SlotsHandle, SlotsHandle) {
    let link = ServerBridge::new();
    let data_link = link.clone();
    let (data, port) = on_slots(2, move |slot, server: Server| {
        server
            .route_by(HashPlacement::new(slot.count()), data_router(read))
            .bridge(&data_link)
            .add_service(Echo {
                who: format!("data/{}", slot.id()),
            })
    })
    .await;
    let (control, _) = on_slots(2, move |slot, server: Server| {
        server
            .route_by(HashPlacement::new(slot.count()), control_router)
            .bridge(&link)
            .add_service(Echo {
                who: format!("control/{}", slot.id()),
            })
    })
    .await;
    (port, data, control)
}

async fn echo(port: SocketAddr, value: i64) -> Result<Msg, Status> {
    let endpoint = Endpoint::from_shared(format!("http://{port}")).unwrap();
    let c = Client::new(endpoint.connect_lazy());
    let reply = c
        .unary(
            Request::new(Msg {
                value,
                ..Msg::default()
            }),
            "/test.Echo/Echo",
            Codec::default(),
        )
        .await;
    c.inner().close();
    Ok(reply?.into_inner())
}

#[test]
fn a_message_read_at_one_end_routes_the_call_at_the_other() {
    rt::test(|| async {
        let (port, data, control) = ends(true).await;
        let placement = HashPlacement::new(2);
        for owner in 0..2 {
            // Even: routed on the data end by its message.
            let even = (0..)
                .map(|v| v * 2)
                .find(|&v| placement.owner(v).get() == owner)
                .unwrap();
            let reply = echo(port, even as i64).await.unwrap();
            assert_eq!(reply.text, format!("data/{owner}"));
            assert_eq!(reply.value, even as i64);
            // Odd: read on the data end, crossed with its message, and
            // routed by it on the control end without a second read.
            let odd = (0..)
                .map(|v| v * 2 + 1)
                .find(|&v| placement.owner(v).get() == owner)
                .unwrap();
            let reply = echo(port, odd as i64).await.unwrap();
            assert_eq!(reply.text, format!("control/{owner}"));
            assert_eq!(reply.value, odd as i64, "the message crossed intact");
        }
        stop_slots(data).await;
        stop_slots(control).await;
    });
}

#[test]
fn the_far_end_reads_a_message_that_crossed_unread() {
    rt::test(|| async {
        let (port, data, control) = ends(false).await;
        let placement = HashPlacement::new(2);
        for owner in 0..2 {
            let key = placement.key_on(owner);
            let reply = echo(port, key as i64).await.unwrap();
            assert_eq!(reply.text, format!("control/{owner}"));
            assert_eq!(reply.value, key as i64);
        }
        stop_slots(data).await;
        stop_slots(control).await;
    });
}

#[test]
fn a_far_end_router_that_asks_twice_fails_the_call_internal() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let data_link = link.clone();
        let (port, data) = {
            let (data, port) = on_slots(1, move |_slot, server: Server| {
                server
                    .route_by(HashPlacement::new(1), data_router(true))
                    .bridge(&data_link)
                    .add_service(Echo { who: "data".into() })
            })
            .await;
            (port, data)
        };
        let (control, _) = on_slots(1, move |_slot, server: Server| {
            server
                .route_by(HashPlacement::new(1), |_: &RouteRequest<'_>| {
                    Route::ReadMessage
                })
                .bridge(&link)
                .add_service(Echo {
                    who: "control".into(),
                })
        })
        .await;
        let err = echo(port, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Internal);
        stop_slots(data).await;
        stop_slots(control).await;
    });
}

#[test]
fn the_far_end_answers_calls_it_reads_nothing_for() {
    rt::test(|| async {
        // Every call crosses unread; the far end's router asks for it.
        let (port, data, control) = ends(false).await;
        let endpoint = Endpoint::from_shared(format!("http://{port}")).unwrap();
        let c = Client::new(endpoint.connect_lazy());
        // No service serves the path there: Unimplemented, nothing read.
        let msg = Msg {
            value: 1,
            ..Msg::default()
        };
        let none = c
            .unary(
                Request::new(msg.clone()),
                "/test.Nope/Echo",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(none.code(), Code::Unimplemented);
        // An encoding the service there doesn't take: refused before reading.
        #[cfg(feature = "gzip")]
        {
            let gzip = c
                .clone()
                .send_compressed(grpc_compio::codec::CompressionEncoding::Gzip);
            let refused = gzip
                .unary(Request::new(msg), "/test.Echo/Echo", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(refused.code(), Code::Unimplemented);
        }
        // A client that resets while the far end waits for its message.
        let mut h2 = crate::common::connect(port).await;
        let (_answer, mut body) = h2
            .send_request(crate::common::request("/test.Echo/Echo", &[]), false)
            .unwrap();
        rt::sleep(Duration::from_millis(50)).await;
        body.send_reset(h2::Reason::CANCEL);
        // The far end serves on.
        let reply = c
            .unary(
                Request::new(Msg {
                    value: 2,
                    ..Msg::default()
                }),
                "/test.Echo/Echo",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 2);
        c.inner().close();
        stop_slots(data).await;
        stop_slots(control).await;
    });
}

const DENY_ECHO: &str = r#"{
  "name": "no-echo",
  "deny_rules": [{ "name": "echo", "request": { "paths": ["*/Echo"] } }],
  "allow_rules": [{ "name": "rest", "request": { "paths": ["*"] } }]
}"#;

#[test]
fn the_far_ends_policy_checks_a_call_read_at_the_other_end() {
    use grpc_compio::authz::AuthorizationPolicy;

    rt::test(|| async {
        let link = ServerBridge::new();
        let data_link = link.clone();
        // The data end reads the message and lets it through; odd values
        // cross to a control end whose own policy denies them.
        let (data, port) = on_slots(1, move |_slot, server: Server| {
            server
                .route_by(HashPlacement::new(1), data_router(true))
                .bridge(&data_link)
                .add_service(Echo { who: "data".into() })
        })
        .await;
        let (control, _) = on_slots(1, move |_slot, server: Server| {
            server
                .authorization_policy(AuthorizationPolicy::from_json(DENY_ECHO).unwrap())
                .route_by(HashPlacement::new(1), control_router)
                .bridge(&link)
                .add_service(Echo {
                    who: "control".into(),
                })
        })
        .await;
        assert_eq!(echo(port, 2).await.unwrap().text, "data");
        let denied = echo(port, 1).await.unwrap_err();
        assert_eq!(denied.code(), Code::PermissionDenied);
        stop_slots(data).await;
        stop_slots(control).await;
    });
}

/// Places every key by hash, but only when asked (`resolve`).
#[derive(Clone)]
struct OnlyResolves;

impl grpc_compio::routing::Placement for OnlyResolves {
    fn lookup(&self, _key: RouteKey) -> grpc_compio::routing::Lookup {
        grpc_compio::routing::Lookup::Miss
    }

    fn resolve(
        &self,
        key: RouteKey,
        _req: &RouteRequest<'_>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<grpc_compio::routing::SlotId>>>>
    {
        let owner = HashPlacement::new(2).owner(key.get());
        Box::pin(async move { Some(owner) })
    }
}

#[test]
fn the_far_end_reads_then_resolves_where_a_call_goes() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let data_link = link.clone();
        let (data, port) = on_slots(1, move |_slot, server: Server| {
            server
                .route_by(HashPlacement::new(1), data_router(false))
                .bridge(&data_link)
                .add_service(Echo { who: "data".into() })
        })
        .await;
        let (control, _) = on_slots(2, move |slot, server: Server| {
            server
                .route_by(OnlyResolves, control_router)
                .bridge(&link)
                .add_service(Echo {
                    who: format!("control/{}", slot.id()),
                })
        })
        .await;
        let placement = HashPlacement::new(2);
        for owner in 0..2 {
            let key = placement.key_on(owner);
            let reply = echo(port, key as i64).await.unwrap();
            assert_eq!(reply.text, format!("control/{owner}"));
            assert_eq!(reply.value, key as i64);
        }
        stop_slots(data).await;
        stop_slots(control).await;
    });
}

/// The audit records the control end's policy wrote.
static AUDITS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

struct CountAudits;

impl grpc_compio::authz::AuditLogger for CountAudits {
    fn log(&self, _context: &grpc_compio::authz::AuditContext<'_>) {
        AUDITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

const ALLOW_ALL: &str = r#"{
  "name": "all",
  "allow_rules": [{ "name": "all", "request": { "paths": ["*"] } }]
}"#;

#[test]
fn a_call_read_at_the_far_end_is_audited_there_once() {
    use grpc_compio::authz::{AuditCondition, AuthorizationPolicy};
    use std::sync::atomic::Ordering;

    rt::test(|| async {
        let link = ServerBridge::new();
        let data_link = link.clone();
        // Calls cross unread; the control end's router reads them, under a
        // policy that audits what it allows.
        let (data, port) = on_slots(1, move |_slot, server: Server| {
            server
                .route_by(HashPlacement::new(1), data_router(false))
                .bridge(&data_link)
                .add_service(Echo { who: "data".into() })
        })
        .await;
        let (control, _) = on_slots(1, move |_slot, server: Server| {
            let policy = AuthorizationPolicy::from_json(ALLOW_ALL)
                .unwrap()
                .audit_condition(AuditCondition::OnAllow)
                .audit_logger(CountAudits);
            server
                .authorization_policy(policy)
                .route_by(HashPlacement::new(1), control_router)
                .bridge(&link)
                .add_service(Echo {
                    who: "control".into(),
                })
        })
        .await;
        let before = AUDITS.load(Ordering::SeqCst);
        assert_eq!(echo(port, 4).await.unwrap().text, "control");
        assert_eq!(AUDITS.load(Ordering::SeqCst) - before, 1);
        stop_slots(data).await;
        stop_slots(control).await;
    });
}
