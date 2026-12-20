//! The public load-balancing API, end to end, as another crate uses it: a
//! policy of its own in a registry, chosen by the resolver's service config,
//! routing on endpoint attributes and per-call extensions; endpoints with
//! several addresses; resolver errors that keep the config; wrr_locality and
//! ring_hash request hashes. Runs on compio and under the deterministic
//! runtime.

use crate::common;

use std::any::Any;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Instant;

use common::Trigger;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::lb::{
    BuildContext, EndpointId, EndpointPicker, EndpointShardingConfig, FieldErrors, LOCALITY_LABEL,
    LbConfig, LoadBalancer, Locality, Output, PickArgs, PickResult, Picked, PolicyBuilder,
    PolicyWaker, Registry, RequestHash, SubchannelState, Update,
};
use grpc_compio::client::resolver::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::{Channel, ChildChannelConfig, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};
use serde_json::{Map, Value};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

#[derive(Clone)]
struct Who(i64);

impl NamedService for Who {
    const NAME: &'static str = "test.Who";
}

impl Service for Who {
    async fn call(&self, call: Call) -> Status {
        let id = self.0;
        Grpc::new(Codec::default())
            .unary(call, move |req| async move {
                // For the pick-metadata test: the length of `x-pick-data`, as
                // the server received it, instead of the id.
                let value = match req.metadata().get("x-pick-data") {
                    Some(data) => 1000 + data.len() as i64,
                    None => id,
                };
                Ok(Response::new(Num { value }))
            })
            .await
    }
}

struct TestServer {
    addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

fn listen_addr(id: i64) -> SocketAddr {
    let _ = id;
    "127.0.0.1:0".parse().unwrap()
}

fn spawn_on(
    _addr: SocketAddr,
    f: impl Future<Output = Result<(), Error>> + 'static,
) -> rt::JoinHandle<Result<(), Error>> {
    rt::spawn(f)
}

async fn backend(id: i64) -> TestServer {
    backend_at(id, listen_addr(id)).await
}

/// Backend `id`, listening on `addr`.
async fn backend_at(id: i64, addr: SocketAddr) -> TestServer {
    // `addr` may be one a test released earlier: wait for it.
    let listener = common::rebind(addr).await;
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = Server::builder();
    let serving = spawn_on(
        addr,
        server
            .add_service(Who(id))
            .serve_with_listener(listener, stop.clone().wait()),
    );
    TestServer {
        addr,
        stop,
        serving,
    }
}

async fn backends(n: i64) -> Vec<TestServer> {
    let mut out = Vec::new();
    for id in 1..=n {
        out.push(backend(id).await);
    }
    out
}

/// An address nothing listens on.
async fn dead_addr(id: i64) -> SocketAddr {
    let l = Listener::bind(listen_addr(id), ListenerOptions::new())
        .await
        .unwrap();
    l.local_addr().unwrap()
}

async fn stop(channel: Channel, servers: Vec<TestServer>) {
    channel.close();
    for s in servers {
        s.stop.fire();
        s.serving.await.unwrap().unwrap();
    }
}

/// A resolver the test feeds updates and errors.
#[derive(Clone, Default)]
struct Feed(Rc<RefCell<FeedState>>);

/// Updates not yet taken, and the waker of a pending `next`.
type FeedState = (VecDeque<Result<ResolverUpdate, Status>>, Option<Waker>);

impl Feed {
    fn push(&self, update: Result<ResolverUpdate, Status>) {
        let mut s = self.0.borrow_mut();
        s.0.push_back(update);
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }
}

impl NameResolver for Feed {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            match s.0.pop_front() {
                Some(update) => Poll::Ready(update),
                None => {
                    s.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

fn template() -> Endpoint {
    Endpoint::from_static("http://backends:50051")
}

async fn who_with(c: &Client<Channel>, req: Request<Num>) -> Result<i64, Status> {
    let resp = c.unary(req, "/test.Who/Who", Codec::default()).await?;
    Ok(resp.into_inner().value)
}

async fn who(c: &Client<Channel>) -> Result<i64, Status> {
    who_with(c, Request::new(Num { value: 0 })).await
}

async fn spread(c: &Client<Channel>, n: usize) -> BTreeMap<i64, usize> {
    let mut counts = BTreeMap::new();
    for _ in 0..n {
        *counts.entry(who(c).await.unwrap_or(0)).or_default() += 1;
    }
    counts
}

/// Checks that `hits` of `n` random picks fit a share `p`: within six
/// standard deviations of the binomial mean, which a correct policy misses
/// less than once in 10^8 seeds.
fn assert_share(hits: usize, n: usize, p: f64, counts: &BTreeMap<i64, usize>) {
    let mean = n as f64 * p;
    let sd = (n as f64 * p * (1.0 - p)).sqrt();
    let off = (hits as f64 - mean).abs() / sd;
    assert!(
        off <= 6.0,
        "{hits} of {n} is {off:.1} standard deviations from a share of {p}: {counts:?}"
    );
}

// A policy of "another crate": every call goes to the endpoint whose `Tag`
// attribute matches the call's `Want` extension, once it is ready.

/// An endpoint attribute.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Tag(i64);

/// A per-call extension.
#[derive(Debug, Clone, Copy)]
struct Want(i64);

struct ByTag;

#[derive(Debug)]
struct ByTagConfig;

impl PolicyBuilder for ByTag {
    fn name(&self) -> &'static str {
        "by_tag"
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        _registry: &Registry,
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        if config.contains_key("bad") {
            errors.add(&FieldErrors::field(path, "bad"), "is not allowed");
            return None;
        }
        Some(Rc::new(ByTagConfig))
    }
}

impl LbConfig for ByTagConfig {
    fn name(&self) -> &'static str {
        "by_tag"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(ByTagPolicy {
            tags: BTreeMap::new(),
            ready: BTreeMap::new(),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct ByTagPolicy {
    tags: BTreeMap<EndpointId, i64>,
    ready: BTreeMap<i64, EndpointId>,
}

struct ByTagPicker(BTreeMap<i64, EndpointId>);

impl EndpointPicker for ByTagPicker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let Some(Want(tag)) = call.extensions.get::<Want>() else {
            return PickResult::Fail(Status::invalid_argument("no tag wanted"));
        };
        match self.0.get(tag) {
            Some(id) => PickResult::Ready(
                Picked::new(*id)
                    .with_locality(Rc::from(format!("{{zone=tag-{tag}}}")))
                    .with_label("test.tag", tag.to_string()),
            ),
            None => PickResult::Queue,
        }
    }
}

impl ByTagPolicy {
    fn publish(&self, out: &mut Output) {
        let state = if self.ready.is_empty() {
            SubchannelState::Connecting
        } else {
            SubchannelState::Ready
        };
        out.publish(state, Rc::new(ByTagPicker(self.ready.clone())));
    }
}

impl LoadBalancer for ByTagPolicy {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        for endpoint in update.endpoints? {
            if let Some(Tag(tag)) = endpoint.attributes.get::<Tag>() {
                self.tags.insert(endpoint.id, *tag);
                out.connect(endpoint.id);
            }
        }
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _now: Instant,
        out: &mut Output,
    ) {
        let Some(tag) = self.tags.get(&id) else {
            return;
        };
        if state.is_ready() {
            self.ready.insert(*tag, id);
        } else {
            self.ready.remove(tag);
            if matches!(state, SubchannelState::Idle) {
                out.connect(id);
            }
        }
        self.publish(out);
    }

    fn exit_idle(&mut self, _now: Instant, _out: &mut Output) {}
}

fn tagged(servers: &[TestServer]) -> Vec<ResolvedEndpoint> {
    servers
        .iter()
        .zip(1..)
        .map(|(s, tag)| ResolvedEndpoint::new([s.addr]).with_attribute(Tag(tag * 10)))
        .collect()
}

#[test]
fn a_registered_policy_routes_by_attributes_and_extensions() {
    rt::test(|| async {
        let servers = backends(3).await;
        let mut registry = Registry::default();
        registry.register(ByTag);
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone())
            .registry(registry)
            .build();
        // The resolver's service config picks the policy; the first
        // known entry wins.
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"unknown": {}}, {"by_tag": {}}]}"#,
            )));
        let c = Client::new(channel.clone());
        for (want, id) in [(20, 2), (10, 1), (30, 3), (20, 2)] {
            let mut req = Request::new(Num { value: 0 });
            req.extensions_mut().insert(Want(want));
            assert_eq!(who_with(&c, req).await.unwrap(), id);
        }
        let err = who(&c).await.unwrap_err();
        assert_eq!(err.message(), "no tag wanted");
        stop(channel, servers).await;
    });
}

#[test]
fn an_invalid_service_config_keeps_the_last_valid_one() {
    rt::test(|| async {
        let servers = backends(2).await;
        let mut registry = Registry::default();
        registry.register(ByTag);
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone())
            .registry(registry)
            .build();
        let c = Client::new(channel.clone());
        // Invalid before any valid one: calls fail with why.
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {"bad": 1}}]}"#,
            )));
        let err = who(&c).await.unwrap_err();
        assert!(err.message().contains("invalid service config"), "{err:?}");
        assert!(err.message().contains("is not allowed"), "{err:?}");
        // A valid one, then an invalid one: the valid one stays.
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {}}]}"#,
            )));
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {"bad": 1}}]}"#,
            )));
        for _ in 0..5 {
            let mut req = Request::new(Num { value: 0 });
            req.extensions_mut().insert(Want(20));
            req.set_wait_for_ready(true);
            assert_eq!(who_with(&c, req).await.unwrap(), 2);
        }
        stop(channel, servers).await;
    });
}

#[test]
fn resolver_errors_keep_endpoints_and_config() {
    rt::test(|| async {
        let servers = backends(2).await;
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone()).build();
        let endpoints = servers.iter().map(|s| ResolvedEndpoint::new([s.addr]));
        feed.push(Ok(ResolverUpdate::new(endpoints)
            .with_service_config(r#"{"loadBalancingPolicy": "round_robin"}"#)));
        let c = Client::new(channel.clone());
        while spread(&c, 2).await.len() < 2 {}
        feed.push(Err(Status::unavailable("the registry is down")));
        // Still round_robin over both.
        rt::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(spread(&c, 20).await, BTreeMap::from([(1, 10), (2, 10)]));
        stop(channel, servers).await;
    });
}

#[test]
fn an_endpoint_dials_its_addresses_in_turn() {
    rt::test(|| async {
        let servers = backends(1).await;
        let dead = dead_addr(9).await;
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone()).build();
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([
            dead,
            servers[0].addr,
        ])])));
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await.unwrap(), 1);
        stop(channel, servers).await;
    });
}

#[test]
fn wrr_locality_spreads_over_localities_by_weight() {
    rt::test(|| async {
        let servers = backends(3).await;
        let feed = Feed::default();
        let policy = Policy::from_json(
            r#"[{"wrr_locality_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#,
        )
        .unwrap();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .build();
        let in_locality = |s: &TestServer, name: &str, weight| {
            ResolvedEndpoint::new([s.addr]).with_attribute(Locality::new(name, weight))
        };
        feed.push(Ok(ResolverUpdate::new([
            in_locality(&servers[0], "a", 1),
            in_locality(&servers[1], "b", 3),
            in_locality(&servers[2], "off", 0),
        ])));
        let c = Client::new(channel.clone());
        while spread(&c, 4).await.len() < 2 {}
        // Localities are picked at random by weight: "a" gets a quarter.
        // (400 calls tell that from an even split by 11 standard
        // deviations.)
        let counts = spread(&c, 400).await;
        assert!(!counts.contains_key(&3), "{counts:?}");
        assert_eq!(counts[&1] + counts[&2], 400, "{counts:?}");
        assert_share(counts[&1], 400, 0.25, &counts);
        stop(channel, servers).await;
    });
}

#[test]
fn ring_hash_uses_the_request_hash_extension() {
    rt::test(|| async {
        let servers = backends(3).await;
        let feed = Feed::default();
        let policy = Policy::from_json(r#"[{"ring_hash_experimental": {}}]"#).unwrap();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .build();
        feed.push(Ok(ResolverUpdate::new(
            servers.iter().map(|s| ResolvedEndpoint::new([s.addr])),
        )));
        let c = Client::new(channel.clone());
        let mut owners = std::collections::BTreeSet::new();
        for hash in 0..40u64 {
            let hash = hash.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let mut first = None;
            for _ in 0..3 {
                let mut req = Request::new(Num { value: 0 });
                req.extensions_mut().insert(RequestHash(hash));
                let id = who_with(&c, req).await.unwrap();
                assert_eq!(*first.get_or_insert(id), id);
            }
            owners.insert(first.unwrap());
        }
        assert_eq!(owners.len(), 3);
        stop(channel, servers).await;
    });
}

fn at_path(s: &TestServer, path: &[&str]) -> ResolvedEndpoint {
    ResolvedEndpoint::new([s.addr]).with_path(path.iter().copied())
}

#[test]
fn priority_fails_over_and_back() {
    rt::test(|| async {
        let dead = dead_addr(1).await;
        let low = backend(2).await;
        let feed = Feed::default();
        let policy = Policy::from_json(
            r#"[{"priority_experimental": {
                "children": {
                    "high": {"config": [{"round_robin": {}}]},
                    "low": {"config": [{"round_robin": {}}]}
                },
                "priorities": ["high", "low"]}}]"#,
        )
        .unwrap();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .build();
        feed.push(Ok(ResolverUpdate::new([
            ResolvedEndpoint::new([dead]).with_path(["high"]),
            at_path(&low, &["low"]),
        ])));
        let c = Client::new(channel.clone());
        // The high priority's only server is down: calls go to the low one.
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        assert_eq!(who_with(&c, req).await.unwrap(), 2);
        // The high priority's server comes up: calls move back to it once
        // its subchannel reconnects.
        let high = backend_at(1, dead).await;
        let mut moved = false;
        for _ in 0..400 {
            if who(&c).await.unwrap() == 1 {
                moved = true;
                break;
            }
            rt::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(moved, "calls never went back to the high priority");
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(1, 10)]));
        stop(channel, vec![high, low]).await;
    });
}

#[test]
fn weighted_target_spreads_by_target_weight() {
    rt::test(|| async {
        let servers = backends(3).await;
        let feed = Feed::default();
        let policy = Policy::from_json(
            r#"[{"weighted_target_experimental": {"targets": {
                "a": {"weight": 1, "childPolicy": [{"round_robin": {}}]},
                "b": {"weight": 3, "childPolicy": [{"round_robin": {}}]}}}}]"#,
        )
        .unwrap();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .build();
        feed.push(Ok(ResolverUpdate::new([
            at_path(&servers[0], &["a"]),
            at_path(&servers[1], &["b"]),
            at_path(&servers[2], &["b"]),
        ])));
        let c = Client::new(channel.clone());
        while spread(&c, 6).await.len() < 3 {}
        // Targets are picked at random by weight: "a" gets a quarter. With
        // 2400 calls that is 9 standard deviations from a third (calls
        // spread over endpoints instead of targets).
        let counts = spread(&c, 2400).await;
        assert_eq!(counts[&1] + counts[&2] + counts[&3], 2400, "{counts:?}");
        assert_share(counts[&1], 2400, 0.25, &counts);
        // Round robin inside "b".
        assert!(counts[&2].abs_diff(counts[&3]) <= 1, "{counts:?}");
        stop(channel, servers).await;
    });
}

#[test]
fn a_new_policy_from_the_resolver_takes_over_without_failing_calls() {
    rt::test(|| async {
        let servers = backends(2).await;
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone()).build();
        let endpoints = || servers.iter().map(|s| ResolvedEndpoint::new([s.addr]));
        feed.push(Ok(ResolverUpdate::new(endpoints()).with_service_config(
            r#"{"loadBalancingConfig": [{"pick_first": {}}]}"#,
        )));
        let c = Client::new(channel.clone());
        assert_eq!(spread(&c, 10).await, BTreeMap::from([(1, 10)]));
        feed.push(Ok(ResolverUpdate::new(endpoints()).with_service_config(
            r#"{"loadBalancingConfig": [{"round_robin": {}}]}"#,
        )));
        // Calls keep working while round_robin connects, then spread.
        let mut both = false;
        for _ in 0..200 {
            let counts = spread(&c, 4).await;
            assert!(!counts.contains_key(&0), "a call failed: {counts:?}");
            if counts.len() == 2 {
                both = true;
                break;
            }
        }
        assert!(both, "round_robin never took over");
        stop(channel, servers).await;
    });
}

#[test]
fn endpoint_sharding_with_lazy_pick_first_children() {
    rt::test(|| async {
        let servers = backends(3).await;
        let feed = Feed::default();
        let pick_first = Registry::default()
            .parse_json(r#"[{"pick_first": {}}]"#)
            .unwrap();
        let policy = Policy::from_config(Rc::new(EndpointShardingConfig::new(pick_first, true)));
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .build();
        feed.push(Ok(ResolverUpdate::new(
            servers.iter().map(|s| ResolvedEndpoint::new([s.addr])),
        )));
        let c = Client::new(channel.clone());
        while spread(&c, 6).await.len() < 3 {}
        // A child per endpoint, taken in turn.
        assert_eq!(
            spread(&c, 30).await,
            BTreeMap::from([(1, 10), (2, 10), (3, 10)])
        );
        stop(channel, servers).await;
    });
}

// A policy with work of its own outside the channel (as RLS has): it waits
// for a lookup task to finish before it connects, and wakes the channel
// when the task is done.

struct Gated;

#[derive(Debug)]
struct GatedConfig;

impl PolicyBuilder for Gated {
    fn name(&self) -> &'static str {
        "gated"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(GatedConfig))
    }
}

impl LbConfig for GatedConfig {
    fn name(&self) -> &'static str {
        "gated"
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(GatedPolicy {
            waker: ctx.waker().clone(),
            done: Rc::default(),
            started: false,
            first: None,
            last_now: None,
            connected: false,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct GatedPolicy {
    waker: PolicyWaker,
    /// Set by the lookup task.
    done: Rc<std::cell::Cell<bool>>,
    started: bool,
    first: Option<EndpointId>,
    last_now: Option<Instant>,
    connected: bool,
}

struct To(EndpointId);

impl EndpointPicker for To {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(Picked::new(self.0))
    }
}

impl LoadBalancer for GatedPolicy {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        self.first = update.endpoints?.first().map(|e| e.id);
        self.last_now = Some(now);
        if !self.started {
            self.started = true;
            let (done, waker) = (self.done.clone(), self.waker.clone());
            rt::spawn(async move {
                rt::sleep(std::time::Duration::from_millis(50)).await;
                done.set(true);
                waker.wake();
            })
            .detach();
        }
        out.publish_fixed(SubchannelState::Connecting);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.last_now = Some(now);
        if !self.connected || Some(id) != self.first {
            return;
        }
        match state {
            SubchannelState::Ready => out.publish(SubchannelState::Ready, Rc::new(To(id))),
            SubchannelState::Idle => out.connect(id),
            _ => {}
        }
    }

    fn exit_idle(&mut self, _now: Instant, _out: &mut Output) {}

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.last_now = Some(now);
        if self.done.get() && !self.connected {
            self.connected = true;
            if let Some(id) = self.first {
                out.connect(id);
            }
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        // The lookup is done: run the timer now.
        (self.done.get() && !self.connected)
            .then_some(self.last_now)
            .flatten()
    }
}

#[test]
fn a_policy_wakes_the_channel_when_its_own_work_is_done() {
    rt::test(|| async {
        let servers = backends(1).await;
        let mut registry = Registry::default();
        registry.register(Gated);
        let policy = Policy::from_json_with(&registry, r#"[{"gated": {}}]"#).unwrap();
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .registry(registry)
            .build();
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([servers
            [0]
        .addr])])));
        let c = Client::new(channel.clone());
        // Nothing but the wake runs the policy once the lookup is done.
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        assert_eq!(who_with(&c, req).await.unwrap(), 1);
        stop(channel, servers).await;
    });
}

// A picker that adds metadata to the calls it picks for (as RLS adds
// x-google-rls-data).

struct Tagging;

#[derive(Debug)]
struct TaggingConfig;

impl PolicyBuilder for Tagging {
    fn name(&self) -> &'static str {
        "tagging"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(TaggingConfig))
    }
}

impl LbConfig for TaggingConfig {
    fn name(&self) -> &'static str {
        "tagging"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(TaggingPolicy { first: None })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct TaggingPolicy {
    first: Option<EndpointId>,
}

struct TagPicker(EndpointId);

impl EndpointPicker for TagPicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        let mut metadata = grpc_compio::metadata::MetadataMap::new();
        metadata.insert("x-pick-data", "picked".parse().unwrap());
        PickResult::Ready(Picked::new(self.0).with_metadata(metadata))
    }
}

impl LoadBalancer for TaggingPolicy {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        self.first = update.endpoints?.first().map(|e| e.id);
        if let Some(id) = self.first {
            out.connect(id);
        }
        out.publish_fixed(SubchannelState::Connecting);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _now: Instant,
        out: &mut Output,
    ) {
        if Some(id) == self.first && state.is_ready() {
            out.publish(SubchannelState::Ready, Rc::new(TagPicker(id)));
        }
    }

    fn exit_idle(&mut self, _now: Instant, _out: &mut Output) {}
}

#[test]
fn a_picker_adds_metadata_to_the_call() {
    rt::test(|| async {
        let servers = backends(1).await;
        let mut registry = Registry::default();
        registry.register(Tagging);
        let policy = Policy::from_json_with(&registry, r#"[{"tagging": {}}]"#).unwrap();
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .registry(registry)
            .build();
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([servers
            [0]
        .addr])])));
        let c = Client::new(channel.clone());
        // The server sees the picker's value, which replaced the call's.
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        req.metadata_mut()
            .insert("x-pick-data", "from-the-call".parse().unwrap());
        assert_eq!(
            who_with(&c, req).await.unwrap(),
            1000 + "picked".len() as i64
        );
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        assert_eq!(who_with(&c, req).await.unwrap(), 1006);
        stop(channel, servers).await;
    });
}

/// Records the locality each call's attempts were picked in.
#[derive(Clone)]
struct Localities(Rc<RefCell<Vec<String>>>);

impl CallObserver for Localities {
    type Span = Localities;

    fn on_start(&self, _call: &CallInfo<'_>) -> Localities {
        self.clone()
    }
}

impl CallSpan for Localities {
    fn on_locality(&self, locality: &str) {
        self.0.borrow_mut().push(locality.to_owned());
    }

    fn on_end(self, _status: &Status, _elapsed: std::time::Duration) {}
}

#[test]
fn a_picks_locality_reaches_the_calls_events() {
    rt::test(|| async {
        let servers = backends(2).await;
        let mut registry = Registry::default();
        registry.register(ByTag);
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone())
            .registry(registry)
            .build();
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {}}]}"#,
            )));
        let seen = Rc::new(RefCell::new(Vec::new()));
        let c = Client::new(channel.clone().observer(Localities(seen.clone())));
        for want in [20, 10, 20] {
            let mut req = Request::new(Num { value: 0 });
            req.extensions_mut().insert(Want(want));
            let resp = c
                .unary(req, "/test.Who/Who", Codec::default())
                .await
                .unwrap();
            assert_eq!(resp.into_inner().value, want / 10);
        }
        assert_eq!(
            *seen.borrow(),
            ["{zone=tag-20}", "{zone=tag-10}", "{zone=tag-20}"]
        );
        stop(channel, servers).await;
    });
}

/// Records every optional label each call's attempts were picked with.
#[derive(Clone)]
struct Labels(Rc<RefCell<Vec<(String, String)>>>);

impl CallObserver for Labels {
    type Span = Labels;

    fn on_start(&self, _call: &CallInfo<'_>) -> Labels {
        self.clone()
    }
}

impl CallSpan for Labels {
    fn on_optional_label(&self, key: &str, value: &str) {
        self.0.borrow_mut().push((key.to_owned(), value.to_owned()));
    }

    fn on_end(self, _status: &Status, _elapsed: std::time::Duration) {}
}

#[test]
fn a_picks_optional_labels_reach_the_calls_events_in_order() {
    rt::test(|| async {
        let servers = backends(2).await;
        let mut registry = Registry::default();
        registry.register(ByTag);
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone())
            .registry(registry)
            .build();
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {}}]}"#,
            )));
        let labels = Rc::new(RefCell::new(Vec::new()));
        let localities = Rc::new(RefCell::new(Vec::new()));
        let c = Client::new(
            channel
                .clone()
                .observer(Labels(labels.clone()))
                .observer(Localities(localities.clone())),
        );
        let mut req = Request::new(Num { value: 0 });
        req.extensions_mut().insert(Want(10));
        c.unary(req, "/test.Who/Who", Codec::default())
            .await
            .unwrap();
        let owned = |k: &str, v: &str| (k.to_owned(), v.to_owned());
        assert_eq!(
            *labels.borrow(),
            [
                owned(LOCALITY_LABEL, "{zone=tag-10}"),
                owned("test.tag", "10")
            ],
            "every label, in the order the pick set them"
        );
        // A span that keeps the default hears only the locality.
        assert_eq!(*localities.borrow(), ["{zone=tag-10}"]);
        stop(channel, servers).await;
    });
}

#[test]
fn a_label_set_again_replaces_its_value() {
    rt::test(|| async {
        let picked = Picked::new(1)
            .with_label("a", "1")
            .with_locality(Rc::from("here"))
            .with_label("a", "2");
        assert_eq!(picked.label("a"), Some("2"));
        assert_eq!(picked.locality(), Some("here"));
        assert_eq!(picked.label(LOCALITY_LABEL), Some("here"));
        let all: Vec<(&str, &str)> = picked.labels().collect();
        assert_eq!(all, [("a", "2"), (LOCALITY_LABEL, "here")]);
        assert_eq!(Picked::new(2).locality(), None);
    });
}

/// Builds the tagging policy, keeping the child channel settings its
/// context had (gRFC A110).
struct ChildMaker(Rc<RefCell<Vec<Option<ChildChannelConfig>>>>);

#[derive(Debug)]
struct ChildMakerConfig(Rc<RefCell<Vec<Option<ChildChannelConfig>>>>);

impl PolicyBuilder for ChildMaker {
    fn name(&self) -> &'static str {
        "child_maker"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(ChildMakerConfig(self.0.clone())))
    }
}

impl LbConfig for ChildMakerConfig {
    fn name(&self) -> &'static str {
        "child_maker"
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        // A child of the policy gets the same settings.
        let child = ctx.with_seed(7);
        assert_eq!(
            child.child_channels().is_some(),
            ctx.child_channels().is_some(),
            "a child context keeps the settings"
        );
        self.0.borrow_mut().push(ctx.child_channels().cloned());
        Box::new(TaggingPolicy { first: None })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Records the method of each call it sees. `Send` and `Sync`, so it can go
/// on an endpoint.
#[derive(Clone, Default)]
struct Paths(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

struct Unseen;

impl CallSpan for Unseen {
    fn on_end(self, _status: &Status, _elapsed: std::time::Duration) {}
}

impl CallObserver for Paths {
    type Span = Unseen;

    fn on_start(&self, call: &CallInfo<'_>) -> Unseen {
        let mut seen = self.0.lock().expect("not poisoned");
        seen.push(call.path().to_owned());
        Unseen
    }
}

impl Paths {
    fn seen(&self) -> Vec<String> {
        self.0.lock().expect("not poisoned").clone()
    }
}

#[test]
fn a_policy_opens_child_channels_with_the_channels_child_config() {
    rt::test(|| async {
        let servers = backends(2).await;
        let built = Rc::new(RefCell::new(Vec::new()));
        let mut registry = Registry::default();
        registry.register(ChildMaker(built.clone()));
        let policy = Policy::from_json_with(&registry, r#"[{"child_maker": {}}]"#).unwrap();
        let (parent, child, grandchild_seen) =
            (Paths::default(), Paths::default(), Paths::default());
        let children = ChildChannelConfig::new()
            .configure({
                let child = child.clone();
                move |e| e.observer(child.clone())
            })
            // Configurators run in order; the component's URI still wins.
            .configure(|e| e.timeout(std::time::Duration::from_secs(30)));
        assert!(
            format!("{children:?}").contains("configurators: 2"),
            "{children:?}"
        );
        let feed = Feed::default();
        let channel = Channel::balanced(
            template()
                .observer(parent.clone())
                .child_channel_config(children),
            feed.clone(),
        )
        .policy(policy)
        .registry(registry)
        .build();
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([servers
            [0]
        .addr])])));
        let c = Client::new(channel.clone());
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        who_with(&c, req).await.unwrap();

        // The policy's context had the settings; open a child channel the
        // way a component does.
        let config = built.borrow()[0]
            .clone()
            .expect("the channel's child config");
        let endpoint = config
            .endpoint(format!("http://{}", servers[1].addr))
            .expect("a valid URI");
        assert_eq!(endpoint.uri().port_u16(), Some(servers[1].addr.port()));
        // It carries the settings on to its own children.
        let grandchild = endpoint
            .child_channels()
            .expect("carried on")
            .apply(Endpoint::from_static("http://grandchild").observer(grandchild_seen.clone()));
        assert!(grandchild.child_channels().is_some());
        let child_channel = endpoint.connect_lazy();
        let on_child = Client::new(child_channel.clone());
        assert_eq!(who(&on_child).await.unwrap(), 2);
        // The child observer saw only the child channel's call; the parent
        // doesn't apply its child config to itself.
        assert_eq!(child.seen(), ["/test.Who/Who"]);
        assert_eq!(parent.seen(), ["/test.Who/Who"]);
        assert!(grandchild_seen.seen().is_empty());
        child_channel.close();
        stop(channel, servers).await;
    });
}

#[test]
fn a_channel_without_child_config_gives_its_policy_none() {
    rt::test(|| async {
        let servers = backends(1).await;
        let built = Rc::new(RefCell::new(Vec::new()));
        let mut registry = Registry::default();
        registry.register(ChildMaker(built.clone()));
        let policy = Policy::from_json_with(&registry, r#"[{"child_maker": {}}]"#).unwrap();
        let feed = Feed::default();
        let channel = Channel::balanced(template(), feed.clone())
            .policy(policy)
            .registry(registry)
            .build();
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([servers
            [0]
        .addr])])));
        let c = Client::new(channel.clone());
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        who_with(&c, req).await.unwrap();
        assert!(
            built.borrow().iter().all(Option::is_none),
            "{:?}",
            built.borrow()
        );
        assert!(template().child_channels().is_none());
        assert!(
            template()
                .child_channel_config(ChildChannelConfig::new())
                .child_channel_config(None)
                .child_channels()
                .is_none()
        );
        stop(channel, servers).await;
    });
}
