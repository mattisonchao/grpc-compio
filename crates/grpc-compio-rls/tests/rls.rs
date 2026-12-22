//! RlsChannel end to end, against a fake lookup service written as a
//! grpc-compio server: routing by header, the header data, caching,
//! failures with and without a default target, and stale refreshes.
//! Runs on compio and on compio-sim.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use grpc_compio::client::Grpc as Client;
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status, rt};
use grpc_compio_rls::pb::route_lookup_request::Reason;
use grpc_compio_rls::pb::route_lookup_service_server::{
    RouteLookupService, RouteLookupServiceServer,
};
use grpc_compio_rls::pb::{RouteLookupRequest, RouteLookupResponse};
use grpc_compio_rls::{RlsChannel, RouteLookup};
use serde_json::json;

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {}

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    rls_data: String,
}

/// A backend answering `/test.Svc/Who` with its name and the RLS header
/// data it got.
struct Backend(&'static str);

impl NamedService for Backend {
    const NAME: &'static str = "test.Svc";
}

impl Service for Backend {
    async fn call(&self, call: Call) -> Status {
        let name = self.0;
        Grpc::new(ProstCodec::<Reply, Ask>::default())
            .unary(call, move |req: Request<Ask>| async move {
                let rls_data = req
                    .metadata()
                    .get("x-google-rls-data")
                    .map(|v| v.to_str().unwrap().to_owned())
                    .unwrap_or_default();
                Ok(Response::new(Reply {
                    name: name.to_owned(),
                    rls_data,
                }))
            })
            .await
    }
}

/// The fake lookup service: answers each `user` key from a table it can
/// change, and keeps every request.
/// Each user's answer: targets, or a failure.
type Table = HashMap<String, Result<Vec<String>, Code>>;

#[derive(Clone, Default)]
struct FakeRls {
    table: Rc<RefCell<Table>>,
    requests: Rc<RefCell<Vec<RouteLookupRequest>>>,
}

impl FakeRls {
    fn answer(&self, user: &str, answer: Result<Vec<String>, Code>) {
        self.table.borrow_mut().insert(user.to_owned(), answer);
    }

    fn requests_for(&self, user: &str) -> Vec<RouteLookupRequest> {
        self.requests
            .borrow()
            .iter()
            .filter(|r| r.key_map.get("user").map(String::as_str) == Some(user))
            .cloned()
            .collect()
    }
}

impl RouteLookupService for FakeRls {
    async fn route_lookup(
        &self,
        request: Request<RouteLookupRequest>,
    ) -> Result<Response<RouteLookupResponse>, Status> {
        let request = request.into_inner();
        self.requests.borrow_mut().push(request.clone());
        let user = request.key_map.get("user").cloned().unwrap_or_default();
        match self.table.borrow().get(&user) {
            Some(Ok(targets)) => Ok(Response::new(RouteLookupResponse {
                targets: targets.clone(),
                header_data: match user.as_str() {
                    "nohdr" => String::new(),
                    "badhdr" => "bad\nvalue".to_owned(),
                    _ => format!("data-for-{user}"),
                },
                extensions: Vec::new(),
            })),
            Some(Err(code)) => Err(Status::new(*code, "lookup refused")),
            None => Err(Status::not_found("no such user")),
        }
    }
}

#[derive(Clone, Default)]
struct Stop(Rc<RefCell<(bool, Option<Waker>)>>);

impl Stop {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

async fn listener() -> (Listener, SocketAddr) {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

/// The fake lookup service and backends `a`, `b` and `fallback`.
struct World {
    rls: FakeRls,
    rls_addr: SocketAddr,
    backends: HashMap<&'static str, SocketAddr>,
    stop: Stop,
}

impl World {
    async fn start() -> World {
        let stop = Stop::default();
        let rls = FakeRls::default();
        let (l, rls_addr) = listener().await;
        let router = Server::builder().add_service(RouteLookupServiceServer::new(rls.clone()));
        rt::spawn(router.listener(l).serve_with_shutdown(stop.clone().wait())).detach();
        let mut backends = HashMap::new();
        for name in ["a", "b", "fallback"] {
            let (l, addr) = listener().await;
            let router = Server::builder().add_service(Backend(name));
            rt::spawn(router.listener(l).serve_with_shutdown(stop.clone().wait())).detach();
            backends.insert(name, addr);
        }
        World {
            rls,
            rls_addr,
            backends,
            stop,
        }
    }

    fn target(&self, name: &str) -> String {
        self.backends[name].to_string()
    }

    fn config(&self, extra: serde_json::Value) -> RouteLookup {
        let mut config = json!({
            "grpcKeybuilders": [{
                "names": [{"service": "test.Svc"}],
                "headers": [{"key": "user", "names": ["x-user"]}],
                "extraKeys": {"host": "host", "method": "method"},
            }],
            "lookupService": self.rls_addr.to_string(),
            "lookupServiceTimeout": "2s",
        });
        for (k, v) in extra.as_object().unwrap() {
            config[k] = v.clone();
        }
        RouteLookup::from_json(&config).unwrap()
    }

    fn client(&self, config: RouteLookup) -> Client<RlsChannel<grpc_compio::client::Channel>> {
        Client::new(RlsChannel::new(config, "service.example.com"))
    }
}

async fn who(
    c: &Client<RlsChannel<grpc_compio::client::Channel>>,
    user: &str,
) -> Result<Reply, Status> {
    let mut request = Request::new(Ask {});
    request
        .metadata_mut()
        .insert("x-user", MetadataValue::try_from(user).unwrap());
    c.unary(
        request,
        "/test.Svc/Who",
        ProstCodec::<Ask, Reply>::default(),
    )
    .await
    .map(Response::into_inner)
}

#[test]
fn routes_each_key_to_its_target() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("alice", Ok(vec![world.target("a")]));
        world
            .rls
            .answer("bob", Ok(vec!["no such target".into(), world.target("b")]));
        let c = world.client(world.config(json!({})));

        let reply = who(&c, "alice").await.unwrap();
        assert_eq!(reply.name, "a");
        assert_eq!(reply.rls_data, "data-for-alice");
        // The first target can't be dialed as a URI; the next one is used.
        assert_eq!(who(&c, "bob").await.unwrap().name, "b");
        // Cached: no second lookup.
        for _ in 0..3 {
            assert_eq!(who(&c, "alice").await.unwrap().name, "a");
        }
        let requests = world.rls.requests_for("alice");
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.target_type, "grpc");
        assert_eq!(request.reason, Reason::Miss as i32);
        assert_eq!(request.key_map["host"], "service.example.com");
        assert_eq!(request.key_map["method"], "Who");
        world.stop.fire();
    });
}

#[test]
fn concurrent_calls_share_one_lookup() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("alice", Ok(vec![world.target("a")]));
        let c = world.client(world.config(json!({})));
        let calls: Vec<_> = (0..10)
            .map(|_| {
                let c = c.clone();
                rt::spawn(async move { who(&c, "alice").await.map(|r| r.name) })
            })
            .collect();
        for call in calls {
            assert_eq!(call.await.unwrap().unwrap(), "a");
        }
        assert_eq!(world.rls.requests_for("alice").len(), 1);
        world.stop.fire();
    });
}

#[test]
fn failed_lookups_fail_or_use_the_default_target() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("eve", Err(Code::PermissionDenied));
        world.rls.answer("nobody", Ok(vec![]));

        let c = world.client(world.config(json!({})));
        for user in ["eve", "nobody", "unknown"] {
            let err = who(&c, user).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable, "{user}: {err:?}");
        }
        // Backing off: no new lookup for a while.
        assert_eq!(who(&c, "eve").await.unwrap_err().code(), Code::Unavailable);
        assert_eq!(world.rls.requests_for("eve").len(), 1);

        let c = world.client(world.config(json!({"defaultTarget": world.target("fallback")})));
        let reply = who(&c, "eve").await.unwrap();
        assert_eq!(reply.name, "fallback");
        assert_eq!(reply.rls_data, "", "no header data on the default target");
        world.stop.fire();
    });
}

#[test]
fn back_off_ends_and_the_lookup_is_retried() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("carol", Err(Code::Internal));
        let c = world.client(world.config(json!({})));
        assert!(who(&c, "carol").await.is_err());
        world.rls.answer("carol", Ok(vec![world.target("b")]));
        // The first back-off is at most 1.2 s.
        rt::sleep(Duration::from_millis(1300)).await;
        assert_eq!(who(&c, "carol").await.unwrap().name, "b");
        assert_eq!(world.rls.requests_for("carol").len(), 2);
        world.stop.fire();
    });
}

#[test]
fn stale_answers_are_refreshed_in_the_background() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("dave", Ok(vec![world.target("a")]));
        let c = world.client(world.config(json!({"maxAge": "20s", "staleAge": "0.2s"})));
        assert_eq!(who(&c, "dave").await.unwrap().name, "a");
        world.rls.answer("dave", Ok(vec![world.target("b")]));
        rt::sleep(Duration::from_millis(300)).await;
        // Stale: still the old target, and a refresh goes out.
        assert_eq!(who(&c, "dave").await.unwrap().name, "a");
        let mut answered = false;
        for _ in 0..200 {
            if who(&c, "dave").await.unwrap().name == "b" {
                answered = true;
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(answered, "the refresh's answer is used");
        let requests = world.rls.requests_for("dave");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].reason, Reason::Stale as i32);
        assert_eq!(requests[1].stale_header_data, "data-for-dave");
        world.stop.fire();
    });
}

#[test]
fn expired_answers_are_looked_up_again() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("erin", Ok(vec![world.target("a")]));
        let c = world.client(world.config(json!({"maxAge": "0.2s"})));
        assert_eq!(who(&c, "erin").await.unwrap().name, "a");
        world.rls.answer("erin", Ok(vec![world.target("b")]));
        rt::sleep(Duration::from_millis(300)).await;
        assert_eq!(who(&c, "erin").await.unwrap().name, "b");
        let requests = world.rls.requests_for("erin");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].reason, Reason::Miss as i32);
        world.stop.fire();
    });
}

/// Targets with a scheme are used as they are; answers without targets,
/// or whose targets have no channel, fall back to the default target or
/// fail with the first target's error; a lookup service without a channel
/// fails every lookup; dropping the channel stops its owner.
#[test]
fn rls_channel_targets_and_failures() {
    rt::test(|| async {
        let world = World::start().await;
        world
            .rls
            .answer("scheme", Ok(vec![format!("http://{}", world.target("a"))]));
        world.rls.answer("none", Ok(vec![]));
        world.rls.answer("broken", Ok(vec!["broken:1".into()]));
        let c = world.client(world.config(json!({})));
        assert!(format!("{:?}", c.inner()).starts_with("RlsChannel"));
        assert_eq!(who(&c, "scheme").await.unwrap().name, "a");
        let err = who(&c, "none").await.unwrap_err();
        assert!(err.message().contains("no targets"), "{err:?}");

        // A connector that has no channel for `broken:1`, nor for the
        // default target `nowhere:1`.
        let connect = |target: &str| -> Result<grpc_compio::client::Channel, Status> {
            if target.starts_with("broken") || target.starts_with("nowhere") {
                return Err(Status::unavailable(format!("no channel for {target}")));
            }
            Ok(
                grpc_compio::client::Endpoint::from_shared(format!("http://{target}"))
                    .unwrap()
                    .connect_lazy(),
            )
        };
        let config = world.config(json!({}));
        let c = Client::new(RlsChannel::from_connector(config, "h", connect));
        let err = who(&c, "broken").await.unwrap_err();
        assert_eq!(err.message(), "no channel for broken:1");
        let config = world.config(json!({"defaultTarget": "nowhere:1"}));
        let c = Client::new(RlsChannel::from_connector(config, "h", connect));
        let err = who(&c, "broken").await.unwrap_err();
        assert_eq!(err.message(), "no channel for nowhere:1");

        // No channel to the lookup service: every lookup fails.
        let config = world.config(json!({}));
        let lookup = world.rls_addr.to_string();
        let c = Client::new(RlsChannel::from_connector(
            config,
            "h",
            move |target: &str| {
                if target == lookup {
                    return Err(Status::unavailable("no lookup channel"));
                }
                connect(target)
            },
        ));
        let err = who(&c, "scheme").await.unwrap_err();
        assert!(err.message().contains("no lookup channel"), "{err:?}");

        // The owner parks; dropping the last clone wakes it to stop.
        drop(c);
        // A channel dropped before its owner first runs.
        drop(RlsChannel::new(world.config(json!({})), "h"));
        rt::sleep(Duration::from_millis(10)).await;
        world.stop.fire();
    });
}

/// A cache too small for any entry still answers each call, and keeps each
/// answer for its minimum age (5 s, as gRPC C++), so a key asked again at
/// once is not looked up again.
#[test]
fn a_tiny_cache_keeps_young_answers() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("one", Ok(vec![world.target("a")]));
        world.rls.answer("two", Ok(vec![world.target("b")]));
        let c = world.client(world.config(json!({"cacheSizeBytes": "1"})));
        assert_eq!(who(&c, "one").await.unwrap().name, "a");
        assert_eq!(who(&c, "two").await.unwrap().name, "b");
        assert_eq!(who(&c, "one").await.unwrap().name, "a");
        assert_eq!(world.rls.requests_for("one").len(), 1);
        assert_eq!(world.rls.requests_for("two").len(), 1);
        world.stop.fire();
    });
}

/// #140: lookups in flight are kept apart from the size-bounded cache, as
/// gRPC C++ keeps them in a request map. Concurrent calls for different
/// keys on a cache too small for one entry look each key up once, and none
/// is refused by the throttle.
#[test]
fn concurrent_lookups_on_a_tiny_cache_go_once_each() {
    rt::test(|| async {
        let world = World::start().await;
        let users: Vec<String> = (0..8).map(|i| format!("u{i}")).collect();
        let target = |i: usize| if i.is_multiple_of(2) { "a" } else { "b" };
        for (i, user) in users.iter().enumerate() {
            world.rls.answer(user, Ok(vec![world.target(target(i))]));
        }
        let c = world.client(world.config(json!({"cacheSizeBytes": "1"})));
        // The throttle refuses with probability (requests - 2 * accepts) /
        // (requests + 8). Eight lookups answered one at a time first leave
        // it at zero or below while each concurrent key goes out once; a
        // lookup repeated after an eviction would push it above.
        for i in 0..8 {
            let user = format!("warm{i}");
            world.rls.answer(&user, Ok(vec![world.target("a")]));
            assert_eq!(who(&c, &user).await.unwrap().name, "a");
        }
        let calls: Vec<_> = (0..24)
            .map(|n| {
                let (c, user) = (c.clone(), users[n % users.len()].clone());
                rt::spawn(async move { (n % 8, who(&c, &user).await) })
            })
            .collect();
        for call in calls {
            let (i, reply) = call.await.unwrap();
            assert_eq!(reply.unwrap().name, target(i));
        }
        for user in &users {
            assert_eq!(world.rls.requests_for(user).len(), 1, "{user}");
        }
        world.stop.fire();
    });
}

#[path = "rls/direct.rs"]
mod direct;
#[path = "rls/policy.rs"]
mod policy;
