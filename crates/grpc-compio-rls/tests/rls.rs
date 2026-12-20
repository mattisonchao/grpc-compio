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
        rt::spawn(router.serve_with_listener(l, stop.clone().wait())).detach();
        let mut backends = HashMap::new();
        for name in ["a", "b", "fallback"] {
            let (l, addr) = listener().await;
            let router = Server::builder().add_service(Backend(name));
            rt::spawn(router.serve_with_listener(l, stop.clone().wait())).detach();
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

// --- The rls_experimental policy --------------------------------------------

use grpc_compio::client::ChildChannelConfig;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::lb::Registry;
use grpc_compio::client::resolver::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio_rls::{RlsPolicy, TargetSubscriber};
use std::sync::{Arc, Mutex};

/// Hands out one update, then nothing more.
struct OneUpdate(Option<ResolverUpdate>);

impl NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

/// Records which targets are subscribed.
#[derive(Clone, Default)]
struct Subscriptions(Rc<RefCell<Vec<String>>>);

struct Subscription(Subscriptions, String);

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut live = (self.0).0.borrow_mut();
        if let Some(i) = live.iter().position(|t| *t == self.1) {
            live.remove(i);
        }
    }
}

impl TargetSubscriber for Subscriptions {
    fn subscribe(&self, target: &str) -> Box<dyn std::any::Any> {
        self.0.borrow_mut().push(target.to_owned());
        Box::new(Subscription(self.clone(), target.to_owned()))
    }
}

impl World {
    /// A balanced channel whose policy is rls_experimental, with a
    /// pick_first child per target over the endpoints under its name.
    fn policy_client(
        &self,
        extra: serde_json::Value,
        subscriptions: &Subscriptions,
    ) -> Client<Channel> {
        let template = Endpoint::from_static("http://service.example.com");
        self.policy_client_on(template, extra, subscriptions)
    }

    /// [`policy_client`](Self::policy_client), with the channel made from
    /// `template`.
    fn policy_client_on(
        &self,
        template: Endpoint,
        extra: serde_json::Value,
        subscriptions: &Subscriptions,
    ) -> Client<Channel> {
        let mut lookup = json!({
            "grpcKeybuilders": [{
                "names": [{"service": "test.Svc"}],
                "headers": [{"key": "user", "names": ["x-user"]}],
            }],
            "lookupService": self.rls_addr.to_string(),
            "lookupServiceTimeout": "2s",
        });
        for (k, v) in extra.as_object().unwrap() {
            lookup[k] = v.clone();
        }
        let mut registry = Registry::default();
        registry.register(RlsPolicy::new("service.example.com").subscriber(subscriptions.clone()));
        let config = json!([{"rls_experimental": {
            "routeLookupConfig": lookup,
            "childPolicy": [{"pick_first": {}}],
            "childPolicyConfigTargetFieldName": "target",
        }}]);
        let policy = Policy::from_json_with(&registry, &config.to_string()).unwrap();
        let endpoints = self
            .backends
            .iter()
            .map(|(name, addr)| ResolvedEndpoint::new([*addr]).with_path(vec![Rc::from(*name)]));
        let channel = Channel::balanced(template, OneUpdate(Some(ResolverUpdate::new(endpoints))))
            .policy(policy)
            .registry(registry)
            .build();
        Client::new(channel)
    }
}

async fn who_on(c: &Client<Channel>, user: &str) -> Result<String, Status> {
    reply_on(c, user).await.map(|r| r.name)
}

async fn reply_on(c: &Client<Channel>, user: &str) -> Result<Reply, Status> {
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
fn the_policy_routes_each_key_to_its_target_child() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("alice", Ok(vec!["a".into()]));
        // The first target has no endpoints: its child fails, the next is used.
        world
            .rls
            .answer("bob", Ok(vec!["nowhere".into(), "b".into()]));
        let subscriptions = Subscriptions::default();
        let c = world.policy_client(json!({}), &subscriptions);
        // The answer's header data goes with the call.
        let reply = reply_on(&c, "alice").await.unwrap();
        assert_eq!(
            (reply.name.as_str(), reply.rls_data.as_str()),
            ("a", "data-for-alice")
        );
        assert_eq!(who_on(&c, "bob").await.unwrap(), "b");
        // Cached: no second lookup.
        assert_eq!(who_on(&c, "alice").await.unwrap(), "a");
        assert_eq!(world.rls.requests_for("alice").len(), 1);
        let mut live = subscriptions.0.borrow().clone();
        live.sort();
        assert_eq!(live, ["a", "b", "nowhere"]);
        world.stop.fire();
    });
}

#[test]
fn the_policy_falls_back_to_the_default_target() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("carol", Err(Code::Unavailable));
        let subscriptions = Subscriptions::default();
        let with_default =
            world.policy_client(json!({"defaultTarget": "fallback"}), &subscriptions);
        assert_eq!(who_on(&with_default, "carol").await.unwrap(), "fallback");
        assert_eq!(*subscriptions.0.borrow(), ["fallback"]);
        let without = world.policy_client(json!({}), &Subscriptions::default());
        let err = who_on(&without, "carol").await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        world.stop.fire();
    });
}

#[test]
fn expired_answers_drop_their_targets() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("dave", Ok(vec!["a".into()]));
        let subscriptions = Subscriptions::default();
        let c = world.policy_client(json!({"maxAge": "1s"}), &subscriptions);
        assert_eq!(who_on(&c, "dave").await.unwrap(), "a");
        assert_eq!(*subscriptions.0.borrow(), ["a"]);
        rt::sleep(Duration::from_secs(3)).await;
        assert!(
            subscriptions.0.borrow().is_empty(),
            "{:?}",
            subscriptions.0.borrow()
        );
        world.stop.fire();
    });
}

/// Records the method of each call it sees. `Send` and `Sync`, so it can
/// go on an endpoint.
#[derive(Clone, Default)]
struct Paths(Arc<Mutex<Vec<String>>>);

struct Unseen;

impl CallSpan for Unseen {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Paths {
    type Span = Unseen;

    fn on_start(&self, call: &CallInfo<'_>) -> Unseen {
        self.0
            .lock()
            .expect("not poisoned")
            .push(call.path().to_owned());
        Unseen
    }
}

impl Paths {
    fn seen(&self) -> Vec<String> {
        self.0.lock().expect("not poisoned").clone()
    }
}

const LOOKUP: &str = "/grpc.lookup.v1.RouteLookupService/RouteLookup";

#[test]
fn the_lookup_channel_takes_the_child_channel_config() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("erin", Ok(vec!["a".into()]));
        let (parent, child) = (Paths::default(), Paths::default());
        let children = ChildChannelConfig::new().configure({
            let child = child.clone();
            move |e| e.observer(child.clone())
        });
        let template = Endpoint::from_static("http://service.example.com")
            .observer(parent.clone())
            .child_channel_config(children);
        let c = world.policy_client_on(template, json!({}), &Subscriptions::default());
        assert_eq!(who_on(&c, "erin").await.unwrap(), "a");
        // The lookup went on the child channel, with its observer; the
        // parent saw only its own call, and doesn't apply the config.
        assert_eq!(child.seen(), [LOOKUP]);
        assert_eq!(parent.seen(), ["/test.Svc/Who"]);
        world.stop.fire();
    });
}

#[test]
fn an_rls_channel_gives_its_channels_the_child_channel_config() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("fay", Ok(vec![world.target("b")]));
        let child = Paths::default();
        let children = ChildChannelConfig::new().configure({
            let child = child.clone();
            move |e| e.observer(child.clone())
        });
        let channel = RlsChannel::with_child_channels(
            world.config(json!({})),
            "service.example.com",
            children,
        );
        let c = Client::new(channel);
        assert_eq!(who(&c, "fay").await.unwrap().name, "b");
        // The lookup, and the call on the target's channel.
        assert_eq!(child.seen(), [LOOKUP, "/test.Svc/Who"]);
        world.stop.fire();
    });
}

#[test]
fn invalid_policy_configs_are_refused() {
    let mut registry = Registry::default();
    registry.register(RlsPolicy::new("h"));
    let lookup =
        json!({"grpcKeybuilders": [{"names": [{"service": "s"}]}], "lookupService": "rls:1"});
    for bad in [
        json!([{"rls_experimental": {"childPolicy": [{"pick_first": {}}], "childPolicyConfigTargetFieldName": "t"}}]),
        json!([{"rls_experimental": {"routeLookupConfig": lookup, "childPolicyConfigTargetFieldName": "t"}}]),
        json!([{"rls_experimental": {"routeLookupConfig": lookup, "childPolicy": [{"no_such_policy": {}}], "childPolicyConfigTargetFieldName": "t"}}]),
    ] {
        assert!(
            Policy::from_json_with(&registry, &bad.to_string()).is_err(),
            "{bad}"
        );
    }
}

/// Each malformed field of the JSON forms, and invalid proto durations,
/// are refused.
#[test]
fn malformed_configs_are_refused() {
    use grpc_compio_rls::RlsConfig;
    use grpc_compio_rls::pb::RouteLookupConfig;

    let good =
        json!({"grpcKeybuilders": [{"names": [{"service": "s"}]}], "lookupService": "rls:1"});
    assert!(RouteLookup::from_json(&good).is_ok());
    let with = |patch: serde_json::Value| {
        let mut config = good.clone();
        for (k, v) in patch.as_object().unwrap() {
            config[k] = v.clone();
        }
        config
    };
    let builder = |patch: serde_json::Value| {
        let mut b = json!({"names": [{"service": "s"}]});
        for (k, v) in patch.as_object().unwrap() {
            b[k] = v.clone();
        }
        with(json!({"grpcKeybuilders": [b]}))
    };
    for bad in [
        json!([]),
        with(json!({"lookupService": 1})),
        with(json!({"grpcKeybuilders": 1})),
        with(json!({"cacheSizeBytes": "lots"})),
        with(json!({"cacheSizeBytes": true})),
        builder(json!({"headers": [{"key": "k", "names": [1]}]})),
        builder(json!({"headers": [{"key": "k", "names": ["n"], "requiredMatch": "yes"}]})),
        builder(json!({"constantKeys": {"k": 1}})),
        builder(json!({"constantKeys": {"": "v"}})),
    ] {
        assert!(RouteLookup::from_json(&bad).is_err(), "{bad}");
    }
    assert!(RouteLookup::from_json(&with(json!({"cacheSizeBytes": "1024"}))).is_ok());

    let proto = |timeout: prost_types::Duration| RouteLookupConfig {
        grpc_keybuilders: Vec::new(),
        lookup_service: "rls:1".to_owned(),
        lookup_service_timeout: Some(timeout),
        ..Default::default()
    };
    for (seconds, nanos) in [(-1, 0), (0, -1), (0, 1_000_000_000)] {
        let err = RouteLookup::from_proto(&proto(prost_types::Duration { seconds, nanos }));
        assert!(err.is_err(), "{seconds}s {nanos}ns");
    }

    let err = RlsConfig::from_json(
        r#"{"childPolicy": [{"pick_first": {}}], "childPolicyConfigTargetFieldName": "t"}"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("routeLookupConfig"), "{err}");
}

// --- The policy driven directly ----------------------------------------------

use std::time::Instant;

use grpc_compio::client::lb::{
    BuildContext, EndpointId, EndpointPicker, EndpointState, FieldErrors, LbConfig, LoadBalancer,
    LoadReport, Output, PickArgs, PickResult, Picked, PolicyBuilder, SubchannelState, Update,
};
use serde_json::{Map, Value};

/// A child policy that names its target in its picks: it picks endpoint
/// `target.len()`. It refuses the target `bad`, stays silent for `quiet`,
/// fails for `failing`, and publishes again on `exit_idle`, on a load
/// report and once on a timer.
struct Probe;

#[derive(Debug)]
struct ProbeConfig(String);

struct ProbeLb {
    target: String,
    due: Option<Instant>,
}

struct ProbePicker(EndpointId);

impl EndpointPicker for ProbePicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(Picked::new(self.0))
    }
}

impl PolicyBuilder for Probe {
    fn name(&self) -> &'static str {
        "probe"
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        _registry: &Registry,
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let target = config.get("target").and_then(Value::as_str).unwrap_or("");
        if target == "bad" {
            errors.add(path, "the probe refuses target bad");
            return None;
        }
        Some(Rc::new(ProbeConfig(target.to_owned())))
    }
}

impl LbConfig for ProbeConfig {
    fn name(&self) -> &'static str {
        "probe"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(ProbeLb {
            target: self.0.clone(),
            due: None,
        })
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl ProbeLb {
    fn publish(&self, out: &mut Output) {
        match self.target.as_str() {
            "quiet" => {}
            "failing" => out.publish_fixed(SubchannelState::TransientFailure(Status::unavailable(
                "failing child",
            ))),
            target => out.publish(
                SubchannelState::Ready,
                Rc::new(ProbePicker(target.len() as EndpointId)),
            ),
        }
    }
}

impl LoadBalancer for ProbeLb {
    fn update(&mut self, _update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        self.due.get_or_insert(now);
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(&mut self, _: EndpointId, _: &SubchannelState, _: Instant, _: &mut Output) {}

    fn load_report(&mut self, _: EndpointId, _: &LoadReport, _: Instant, out: &mut Output) {
        self.publish(out);
    }

    fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
        self.publish(out);
    }

    fn timer(&mut self, _now: Instant, out: &mut Output) {
        self.due = None;
        self.publish(out);
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.due
    }
}

/// An RLS policy config over probe children.
fn probe_config(registry: &Registry, lookup: serde_json::Value) -> Rc<dyn LbConfig> {
    registry
        .parse(&json!([{"rls_experimental": {
            "routeLookupConfig": lookup,
            "childPolicy": [{"probe": {}}],
            "childPolicyConfigTargetFieldName": "target",
        }}]))
        .unwrap()
}

fn probe_registry() -> Registry {
    let mut registry = Registry::default();
    registry.register(RlsPolicy::new("service.example.com"));
    registry.register(Probe);
    registry
}

/// Picks for `user` until the policy has an answer for it, running the
/// policy's timer in between, as a channel would on its wake.
async fn pick_for(
    lb: &mut Box<dyn LoadBalancer>,
    picker: &mut Rc<dyn EndpointPicker>,
    user: &str,
) -> PickResult {
    let mut metadata = grpc_compio::metadata::MetadataMap::new();
    metadata.insert("x-user", MetadataValue::try_from(user).unwrap());
    let extensions = http::Extensions::new();
    for _ in 0..500 {
        let result = picker.pick(&PickArgs::new("/test.Svc/Who", &metadata, &extensions));
        if !matches!(result, PickResult::Queue) {
            return result;
        }
        rt::sleep(Duration::from_millis(5)).await;
        let mut out = Output::default();
        lb.timer(rt::now(), &mut out);
        if let Some(update) = out.state {
            *picker = update.picker;
        }
    }
    PickResult::Queue
}

fn picked(result: &PickResult) -> (EndpointId, Option<String>) {
    match result {
        PickResult::Ready(p) => (
            p.endpoint,
            p.metadata()
                .and_then(|m| m.get(grpc_compio_rls::RLS_DATA_HEADER))
                .map(|v| v.to_str().unwrap().to_owned()),
        ),
        other => panic!("wanted a pick, got {other:?}"),
    }
}

#[test]
fn the_policy_driven_directly() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("alice", Ok(vec!["aa".into()]));
        world.rls.answer("nohdr", Ok(vec!["aa".into()]));
        world.rls.answer("badhdr", Ok(vec!["aa".into()]));
        world.rls.answer("empty", Ok(vec![]));
        world.rls.answer("refused", Ok(vec!["bad".into()]));
        world.rls.answer("silent", Ok(vec!["quiet".into()]));
        let registry = probe_registry();
        let lookup = json!({
            "grpcKeybuilders": [{
                "names": [{"service": "test.Svc"}],
                "headers": [{"key": "user", "names": ["x-user"]}],
            }],
            "lookupService": format!("http://{}", world.rls_addr),
            "lookupServiceTimeout": "2s",
            "maxAge": "60s",
            "staleAge": "0.05s",
        });
        let config = probe_config(&registry, lookup.clone());
        assert!(format!("{config:?}").starts_with("RlsConfig"));
        let mut lb = config.build(&BuildContext::detached(1));
        let mut endpoint = EndpointState::new(7, "10.0.0.7:1");
        endpoint.path = vec![Rc::from("aa")];
        let mut out = Output::default();
        let update =
            |config: &Rc<dyn LbConfig>| Update::new(Ok(vec![endpoint.clone()]), config.clone());
        lb.update(update(&config), rt::now(), &mut out).unwrap();
        let mut picker = out.state.take().unwrap().picker;

        // Header data: attached, empty, or not a header value.
        let alice = pick_for(&mut lb, &mut picker, "alice").await;
        assert_eq!(picked(&alice), (2, Some("data-for-alice".to_owned())));
        assert_eq!(
            picked(&pick_for(&mut lb, &mut picker, "nohdr").await),
            (2, None)
        );
        assert_eq!(
            picked(&pick_for(&mut lb, &mut picker, "badhdr").await),
            (2, None)
        );
        // An answer without targets is a failed lookup; a target whose
        // child config is refused; a target
        // whose child hasn't published yet.
        let PickResult::Fail(status) = pick_for(&mut lb, &mut picker, "empty").await else {
            panic!("no targets should fail");
        };
        assert!(status.message().contains("no targets"), "{status:?}");
        let PickResult::Fail(status) = pick_for(&mut lb, &mut picker, "refused").await else {
            panic!("a refused child should fail");
        };
        assert!(status.message().contains("\"bad\""), "{status:?}");
        assert!(matches!(
            pick_for(&mut lb, &mut picker, "silent").await,
            PickResult::Queue
        ));

        // A stale answer is still used, and looked up again in the
        // background, as stale.
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(picked(&pick_for(&mut lb, &mut picker, "alice").await).0, 2);
        for _ in 0..200 {
            let mut out = Output::default();
            lb.timer(rt::now(), &mut out);
            if world.rls.requests_for("alice").len() >= 2 {
                break;
            }
            rt::sleep(Duration::from_millis(5)).await;
        }
        let requests = world.rls.requests_for("alice");
        assert_eq!(requests.last().unwrap().reason, Reason::Stale as i32);

        // Children that publish again on exit_idle, a load report, and a
        // timer republish the policy.
        let mut out = Output::default();
        lb.exit_idle(rt::now(), &mut out);
        assert!(out.state.is_some());
        let mut out = Output::default();
        lb.load_report(7, &LoadReport::default(), rt::now(), &mut out);
        assert!(out.state.is_some());

        // A new route lookup config starts a new cache.
        let mut changed = lookup.clone();
        changed["cacheSizeBytes"] = json!(1024);
        let config = probe_config(&registry, changed);
        let mut out = Output::default();
        lb.update(update(&config), rt::now(), &mut out).unwrap();
        let mut picker = out.state.take().unwrap().picker;
        assert_eq!(picked(&pick_for(&mut lb, &mut picker, "alice").await).0, 2);
        world.stop.fire();
    });
}

/// A policy whose only child fails is in TRANSIENT_FAILURE; a lookup
/// service that isn't a usable target fails the lookups.
#[test]
fn the_policy_fails_with_its_children_and_its_lookup_service() {
    rt::test(|| async {
        let registry = probe_registry();
        let config = probe_config(
            &registry,
            json!({
                "grpcKeybuilders": [{"names": [{"service": "test.Svc"}],
                    "headers": [{"key": "user", "names": ["x-user"]}]}],
                "lookupService": "ftp://lookup.example.com:1",
                "defaultTarget": "failing",
            }),
        );
        let mut lb = config.build(&BuildContext::detached(1));
        let mut out = Output::default();
        lb.update(Update::new(Ok(Vec::new()), config), rt::now(), &mut out)
            .unwrap();
        let update = out.state.take().unwrap();
        assert!(update.state.is_failure(), "{:?}", update.state);
        let mut picker = update.picker;
        // The lookup fails at once; with the failing default target, so
        // does the call.
        let result = pick_for(&mut lb, &mut picker, "anyone").await;
        assert!(matches!(result, PickResult::Fail(_)), "{result:?}");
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

/// Policy configs whose child policy entries aren't objects are refused;
/// `Debug` and the key builders' emptiness.
#[test]
fn odd_child_policies_and_formatting() {
    let registry = probe_registry();
    let lookup =
        json!({"grpcKeybuilders": [{"names": [{"service": "s"}]}], "lookupService": "rls:1"});
    for child_policy in [json!([1]), json!([{"probe": 1}])] {
        let bad = json!([{"rls_experimental": {
            "routeLookupConfig": lookup,
            "childPolicy": child_policy,
            "childPolicyConfigTargetFieldName": "target",
        }}]);
        assert!(registry.parse(&bad).is_err(), "{bad}");
    }
    let bad_lookup = json!([{"rls_experimental": {
        "routeLookupConfig": {"lookupService": 1},
        "childPolicy": [{"probe": {}}],
        "childPolicyConfigTargetFieldName": "target",
    }}]);
    assert!(registry.parse(&bad_lookup).is_err());

    let debug = format!("{:?}", RlsPolicy::new("h"));
    assert!(debug.contains("subscriber: false"), "{debug}");
    assert!(
        !RouteLookup::from_json(&lookup)
            .unwrap()
            .key_builders
            .is_empty()
    );
    let none = json!({"grpcKeybuilders": [], "lookupService": "rls:1"});
    assert!(
        RouteLookup::from_json(&none)
            .unwrap()
            .key_builders
            .is_empty()
    );
}

/// A policy whose children never change on `exit_idle` or a load report
/// doesn't publish again.
#[test]
fn the_policy_stays_put_when_its_children_do() {
    rt::test(|| async {
        let registry = probe_registry();
        let config = probe_config(
            &registry,
            json!({
                "grpcKeybuilders": [{"names": [{"service": "test.Svc"}]}],
                "lookupService": "rls.example.com:1",
                "defaultTarget": "quiet",
            }),
        );
        let mut lb = config.build(&BuildContext::detached(1));
        let mut out = Output::default();
        lb.update(Update::new(Ok(Vec::new()), config), rt::now(), &mut out)
            .unwrap();
        let mut out = Output::default();
        lb.exit_idle(rt::now(), &mut out);
        assert!(out.state.is_none());
        lb.load_report(99, &LoadReport::default(), rt::now(), &mut out);
        assert!(out.state.is_none());
    });
}
