//! The public load-balancing API, end to end, as another crate uses it: a
//! policy of its own in a registry, chosen by the resolver's service config,
//! routing on endpoint attributes and per-call extensions; endpoints with
//! several addresses; resolver errors that keep the config; wrr_locality and
//! ring_hash request hashes.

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
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::RequestHash;
use grpc_compio::client::__internal::{
    BuildContext, EndpointId, EndpointPicker, LOCALITY_LABEL, LbConfig, LoadBalancer, Locality,
    Output, PickArgs, PickResult, Picked, PolicyBuilder, PolicyWaker, Registry, Update,
};
use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::lb::SubchannelState;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};
use serde_json::{Map, Value};

mod children;
mod configs;
mod custom;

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
    backend_on(id, common::rebind(addr).await)
}

/// Backend `id`, on `listener` (such as one on a held port).
fn backend_on(id: i64, listener: Listener) -> TestServer {
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = Server::builder();
    let serving = spawn_on(
        addr,
        server
            .add_service(Who(id))
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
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

/// A port nothing listens on, held for the test: a port freed instead
/// could be taken by another test's server, which then answered (#188).
/// A backend can start on it with [`backend_on`] and its listener.
async fn dead_addr(_id: i64) -> common::HeldPort {
    common::HeldPort::new().await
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
