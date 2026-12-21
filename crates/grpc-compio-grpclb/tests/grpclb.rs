//! The grpclb policy end to end, against a fake balancer written as a
//! grpc-compio server: picks follow the server list (with tokens and drops),
//! client load reports, fallback (timeout, balancer down, the balancer's
//! say-so, failing backends), balancer failover and the balancer call starting
//! again.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_core::Stream;
use grpc_compio::client::lb::{GrpclbBalancer, GrpclbBalancers, Policy, Registry};
use grpc_compio::client::resolver::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::{Channel, ChildChannelConfig, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::codec::Streaming;
use grpc_compio::server::{Call, Grpc, Listener, ListenerOptions, NamedService, Server, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status, rt};
use grpc_compio_grpclb::pb::load_balance_request::LoadBalanceRequestType;
use grpc_compio_grpclb::pb::load_balance_response::LoadBalanceResponseType;
use grpc_compio_grpclb::pb::load_balancer_server::{LoadBalancer, LoadBalancerServer};
use grpc_compio_grpclb::pb::{
    ClientStats, FallbackResponse, InitialLoadBalanceResponse, LoadBalanceRequest,
    LoadBalanceResponse, Server as LbServer, ServerList,
};
use grpc_compio_grpclb::{GrpclbPolicy, LB_TOKEN_HEADER};
use serde_json::json;

/// grpc-compio's fake DNS server, for the SRV records of gRFC A5.
#[allow(dead_code)]
#[path = "../../grpc-compio/tests/common/dns.rs"]
mod dns;

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {}

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    token: String,
}

/// A backend answering `/test.Svc/Who` with its name and the `lb-token`
/// it got.
struct Backend(&'static str);

impl NamedService for Backend {
    const NAME: &'static str = "test.Svc";
}

impl Service for Backend {
    async fn call(&self, call: Call) -> Status {
        let name = self.0;
        Grpc::new(ProstCodec::<Reply, Ask>::default())
            .unary(call, move |req: Request<Ask>| async move {
                let token = req
                    .metadata()
                    .get(LB_TOKEN_HEADER)
                    .map(|v| v.to_str().unwrap().to_owned())
                    .unwrap_or_default();
                Ok(Response::new(Reply {
                    name: name.to_owned(),
                    token,
                }))
            })
            .await
    }
}

/// Responses waiting to go out on one balancer call.
#[derive(Default)]
struct Outbox {
    items: RefCell<VecDeque<LoadBalanceResponse>>,
    done: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl Outbox {
    fn push(&self, response: LoadBalanceResponse) {
        self.items.borrow_mut().push_back(response);
        self.wake();
    }

    fn end(&self) {
        self.done.set(true);
        self.wake();
    }

    fn wake(&self) {
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }
}

struct Responses {
    outbox: Rc<Outbox>,
    _reader: rt::JoinHandle<()>,
}

impl Stream for Responses {
    type Item = Result<LoadBalanceResponse, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(r) = self.outbox.items.borrow_mut().pop_front() {
            return Poll::Ready(Some(Ok(r)));
        }
        if self.outbox.done.get() {
            return Poll::Ready(None);
        }
        *self.outbox.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// The fake balancer: answers each call with the responses it is told to,
/// and keeps every request.
#[derive(Clone, Default)]
struct FakeBalancer {
    /// What each new call gets first.
    greeting: Rc<RefCell<Vec<LoadBalanceResponse>>>,
    calls: Rc<RefCell<Vec<Rc<Outbox>>>>,
    requests: Rc<RefCell<Vec<LoadBalanceRequest>>>,
    /// Refuse calls.
    refuse: Rc<Cell<bool>>,
}

impl FakeBalancer {
    fn greet(&self, responses: Vec<LoadBalanceResponse>) {
        *self.greeting.borrow_mut() = responses;
    }

    /// Sends `response` on every open call.
    fn send(&self, response: LoadBalanceResponse) {
        for call in self.calls.borrow().iter().filter(|c| !c.done.get()) {
            call.push(response.clone());
        }
    }

    /// Ends every open call.
    fn end_calls(&self) {
        for call in self.calls.borrow().iter() {
            call.end();
        }
    }

    fn call_count(&self) -> usize {
        self.calls.borrow().len()
    }

    fn names(&self) -> Vec<String> {
        self.requests
            .borrow()
            .iter()
            .filter_map(|r| match &r.load_balance_request_type {
                Some(LoadBalanceRequestType::InitialRequest(i)) => Some(i.name.clone()),
                _ => None,
            })
            .collect()
    }

    fn stats(&self) -> Vec<ClientStats> {
        self.requests
            .borrow()
            .iter()
            .filter_map(|r| match &r.load_balance_request_type {
                Some(LoadBalanceRequestType::ClientStats(s)) => Some(s.clone()),
                _ => None,
            })
            .collect()
    }
}

impl LoadBalancer for FakeBalancer {
    type BalanceLoadStream = Responses;

    async fn balance_load(
        &self,
        request: Request<Streaming<LoadBalanceRequest>>,
    ) -> Result<Response<Responses>, Status> {
        if self.refuse.get() {
            return Err(Status::unavailable("refused"));
        }
        let outbox = Rc::new(Outbox::default());
        for response in self.greeting.borrow().iter() {
            outbox.push(response.clone());
        }
        self.calls.borrow_mut().push(outbox.clone());
        let (requests, done) = (self.requests.clone(), outbox.clone());
        let mut stream = request.into_inner();
        let reader = rt::spawn(async move {
            while let Ok(Some(request)) = stream.message().await {
                requests.borrow_mut().push(request);
            }
            done.end();
        });
        Ok(Response::new(Responses {
            outbox,
            _reader: reader,
        }))
    }
}

fn initial(report_every: Option<Duration>) -> LoadBalanceResponse {
    LoadBalanceResponse {
        load_balance_response_type: Some(LoadBalanceResponseType::InitialResponse(
            InitialLoadBalanceResponse {
                client_stats_report_interval: report_every.map(|d| d.try_into().unwrap()),
            },
        )),
    }
}

/// A server list entry: a backend at `addr` with `token`, or a drop.
enum E<'a> {
    B(SocketAddr, &'a str),
    Drop(&'a str),
}

fn server_list(entries: &[E<'_>]) -> LoadBalanceResponse {
    let servers = entries
        .iter()
        .map(|e| match e {
            E::B(addr, token) => LbServer {
                ip_address: match addr.ip() {
                    std::net::IpAddr::V4(ip) => ip.octets().to_vec(),
                    std::net::IpAddr::V6(ip) => ip.octets().to_vec(),
                },
                port: i32::from(addr.port()),
                load_balance_token: (*token).to_owned(),
                drop: false,
            },
            E::Drop(token) => LbServer {
                load_balance_token: (*token).to_owned(),
                drop: true,
                ..LbServer::default()
            },
        })
        .collect();
    LoadBalanceResponse {
        load_balance_response_type: Some(LoadBalanceResponseType::ServerList(ServerList {
            servers,
        })),
    }
}

fn fallback_response() -> LoadBalanceResponse {
    LoadBalanceResponse {
        load_balance_response_type: Some(LoadBalanceResponseType::FallbackResponse(
            FallbackResponse {},
        )),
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

/// An address nothing listens on.
async fn closed_port() -> SocketAddr {
    let (listener, addr) = listener().await;
    drop(listener);
    addr
}

/// Resolver updates a test hands out as it goes.
#[derive(Clone, Default)]
struct Updates(Rc<RefCell<UpdateQueue>>);

/// The updates not taken yet, and the waker of the resolver waiting for one.
type UpdateQueue = (VecDeque<Result<ResolverUpdate, Status>>, Option<Waker>);

impl Updates {
    fn push(&self, update: ResolverUpdate) {
        self.push_result(Ok(update));
    }

    fn push_result(&self, update: Result<ResolverUpdate, Status>) {
        let mut q = self.0.borrow_mut();
        q.0.push_back(update);
        if let Some(w) = q.1.take() {
            w.wake();
        }
    }
}

impl NameResolver for Updates {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        poll_fn(|cx| {
            let mut q = self.0.borrow_mut();
            match q.0.pop_front() {
                Some(update) => Poll::Ready(update),
                None => {
                    q.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

/// A fake balancer, a second one, and backends `a`, `b` and `fallback`.
struct World {
    lb: FakeBalancer,
    lb_addr: SocketAddr,
    a: SocketAddr,
    b: SocketAddr,
    fallback: SocketAddr,
    stops: Vec<(&'static str, Stop)>,
}

impl World {
    async fn start() -> World {
        let lb = FakeBalancer::default();
        let (l, lb_addr) = listener().await;
        let stop = Stop::default();
        let router = Server::builder().add_service(LoadBalancerServer::new(lb.clone()));
        rt::spawn(router.serve_with_listener(l, stop.clone().wait())).detach();
        let mut stops = vec![("lb", stop)];
        let mut addrs = Vec::new();
        for name in ["a", "b", "fallback"] {
            let (l, addr) = listener().await;
            let stop = Stop::default();
            let router = Server::builder().add_service(Backend(name));
            rt::spawn(router.serve_with_listener(l, stop.clone().wait())).detach();
            stops.push((name, stop));
            addrs.push(addr);
        }
        World {
            lb,
            lb_addr,
            a: addrs[0],
            b: addrs[1],
            fallback: addrs[2],
            stops,
        }
    }

    fn stop(&self, name: &str) {
        for (n, stop) in &self.stops {
            if *n == name {
                stop.fire();
            }
        }
    }

    /// The resolver's update: the `fallback` backend, and `balancers`.
    fn update(&self, balancers: &[SocketAddr]) -> ResolverUpdate {
        let update = ResolverUpdate::new([ResolvedEndpoint::new([self.fallback])]);
        if balancers.is_empty() {
            return update;
        }
        update.with_attribute(GrpclbBalancers::new(
            balancers
                .iter()
                .map(|a| GrpclbBalancer::new(*a, "lb.example.com")),
        ))
    }

    /// A channel whose policy is `grpclb` with `config`, from `policy`,
    /// over the updates of `updates`.
    fn client(
        &self,
        policy: GrpclbPolicy,
        config: serde_json::Value,
        updates: &Updates,
    ) -> Client<Channel> {
        let template = Endpoint::from_static("http://service.example.com");
        self.client_on(template, policy, config, updates)
    }

    /// [`client`](Self::client), with the channel made from `template`.
    fn client_on(
        &self,
        template: Endpoint,
        policy: GrpclbPolicy,
        config: serde_json::Value,
        updates: &Updates,
    ) -> Client<Channel> {
        let mut registry = Registry::default();
        registry.register(policy);
        let list = json!([{ "grpclb": config }]);
        let policy = Policy::from_json_with(&registry, &list.to_string()).unwrap();
        let channel = Channel::balanced(template, updates.clone())
            .policy(policy)
            .registry(registry)
            .build();
        Client::new(channel)
    }

    fn stop_all(&self) {
        for (_, stop) in &self.stops {
            stop.fire();
        }
    }
}

fn policy() -> GrpclbPolicy {
    GrpclbPolicy::new("service.example.com")
}

async fn who(c: &Client<Channel>) -> Result<Reply, Status> {
    c.unary(
        Request::new(Ask {}),
        "/test.Svc/Who",
        ProstCodec::<Ask, Reply>::default(),
    )
    .await
    .map(Response::into_inner)
}

/// `who`, as `name token` or the status code.
async fn pick(c: &Client<Channel>) -> String {
    match who(c).await {
        Ok(r) if r.token.is_empty() => r.name,
        Ok(r) => format!("{} {}", r.name, r.token),
        Err(s) => format!("{:?}", s.code()),
    }
}

/// Calls until one goes to `name`, for up to 5 s.
async fn until(c: &Client<Channel>, name: &str) {
    for _ in 0..500 {
        if pick(c).await.split(' ').next() == Some(name) {
            return;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("no call went to {name}");
}

#[test]
fn picks_follow_the_server_list_with_its_tokens() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![
            initial(None),
            server_list(&[E::B(w.a, "ta"), E::B(w.b, "tb"), E::B(w.a, "ta2")]),
        ]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        // Each backend entry in turn, once all are connected; `a` is listed
        // twice, with its tokens.
        until(&c, "b").await;
        let mut seen = Vec::new();
        for _ in 0..6 {
            seen.push(pick(&c).await);
        }
        seen.sort();
        assert_eq!(seen, ["a ta", "a ta", "a ta2", "a ta2", "b tb", "b tb"]);
        assert_eq!(w.lb.names(), ["service.example.com"]);
        // A new list replaces it.
        w.lb.send(server_list(&[E::B(w.b, "only-b")]));
        for _ in 0..500 {
            if pick(&c).await == "b only-b" {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        for _ in 0..3 {
            assert_eq!(pick(&c).await, "b only-b");
        }
        w.stop_all();
    });
}

#[test]
fn the_config_names_the_service_and_the_child_policy() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta"), E::B(w.b, "tb")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let config = json!({"serviceName": "other.svc", "childPolicy": [{"pick_first": {}}]});
        let c = w.client(policy(), config, &updates);
        until(&c, "a").await;
        // pick_first: every call to the first backend.
        for _ in 0..5 {
            assert_eq!(pick(&c).await, "a ta");
        }
        assert_eq!(w.lb.names(), ["other.svc"]);
        w.stop_all();
    });
}

#[test]
fn drops_fail_calls_and_are_reported() {
    rt::test(|| async {
        let w = World::start().await;
        let every = Duration::from_millis(100);
        w.lb.greet(vec![
            initial(Some(every)),
            server_list(&[
                E::B(w.a, "ta"),
                E::Drop("rate-limit"),
                E::Drop("rate-limit"),
                E::Drop("load"),
            ]),
        ]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        rt::sleep(every * 3).await;
        let before = w.lb.stats().len();
        let mut picks = Vec::new();
        for _ in 0..8 {
            picks.push(pick(&c).await);
        }
        let dropped = picks.iter().filter(|p| *p == "Unavailable").count();
        assert_eq!(dropped, 6, "{picks:?}");
        // A drop fails a call even when it waits for ready.
        let mut drop_seen = false;
        for _ in 0..4 {
            let mut request = Request::new(Ask {});
            request.set_wait_for_ready(true);
            let r = c
                .unary(
                    request,
                    "/test.Svc/Who",
                    ProstCodec::<Ask, Reply>::default(),
                )
                .await;
            if let Err(status) = r {
                assert_eq!(status.code(), Code::Unavailable);
                assert_eq!(status.message(), "drop directed by grpclb balancer");
                drop_seen = true;
            }
        }
        assert!(drop_seen);
        rt::sleep(every * 3).await;
        let reports: Vec<ClientStats> = w.lb.stats().split_off(before);
        let sum = |f: fn(&ClientStats) -> i64| reports.iter().map(f).sum::<i64>();
        assert_eq!(sum(|s| s.num_calls_started), 12);
        assert_eq!(sum(|s| s.num_calls_finished), 12);
        assert_eq!(sum(|s| s.num_calls_finished_known_received), 3);
        assert_eq!(sum(|s| s.num_calls_finished_with_client_failed_to_send), 0);
        let drops = |token: &str| {
            reports
                .iter()
                .flat_map(|s| &s.calls_finished_with_drop)
                .filter(|d| d.load_balance_token == token)
                .map(|d| d.num_calls)
                .sum::<i64>()
        };
        assert_eq!((drops("rate-limit"), drops("load")), (6, 3));
        assert!(reports.iter().all(|s| s.timestamp.is_some()));
        // With nothing to count, one empty report and then none.
        rt::sleep(every * 5).await;
        let quiet = w.lb.stats().len();
        rt::sleep(every * 5).await;
        assert_eq!(w.lb.stats().len(), quiet);
        let last = w.lb.stats().pop().unwrap();
        assert_eq!(last.num_calls_started, 0);
        w.stop_all();
    });
}

#[test]
fn falls_back_until_the_first_server_list() {
    rt::test(|| async {
        let w = World::start().await;
        // The balancer takes the call but says nothing.
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let p = policy().fallback_timeout(Duration::from_millis(200));
        let c = w.client(p, json!({}), &updates);
        assert_eq!(pick(&c).await, "fallback");
        // The first list ends fallback.
        w.lb.send(server_list(&[E::B(w.a, "ta")]));
        until(&c, "a").await;
        assert_eq!(pick(&c).await, "a ta");
        w.stop_all();
    });
}

#[test]
fn falls_back_at_once_without_balancers_or_when_they_are_down() {
    rt::test(|| async {
        let w = World::start().await;
        // No balancer named: the resolver's backends.
        let updates = Updates::default();
        updates.push(w.update(&[]));
        let c = w.client(policy(), json!({}), &updates);
        assert_eq!(pick(&c).await, "fallback");
        // The only balancer is down: the call fails before any list.
        let updates = Updates::default();
        updates.push(w.update(&[closed_port().await]));
        let start = rt::now();
        let c = w.client(policy(), json!({}), &updates);
        assert_eq!(pick(&c).await, "fallback");
        assert!(
            rt::now() - start < Duration::from_secs(5),
            "well before the fallback timeout"
        );
        w.stop_all();
    });
}

#[test]
fn the_balancer_can_order_fallback() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        // A response of a kind the client doesn't know is ignored.
        w.lb.send(LoadBalanceResponse::default());
        w.lb.send(fallback_response());
        until(&c, "fallback").await;
        w.lb.send(server_list(&[E::B(w.b, "tb")]));
        until(&c, "b").await;
        assert_eq!(pick(&c).await, "b tb");
        w.stop_all();
    });
}

#[test]
fn fails_over_to_the_next_balancer() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[closed_port().await, w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        assert_eq!(pick(&c).await, "a ta");
        w.stop_all();
    });
}

#[test]
fn the_balancer_call_starts_again_and_the_list_stays() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        assert_eq!(w.lb.call_count(), 1);
        w.lb.greet(vec![]);
        w.lb.end_calls();
        // The call had answered: the next one starts at once.
        for _ in 0..100 {
            if w.lb.call_count() == 2 {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(w.lb.call_count(), 2);
        assert_eq!(pick(&c).await, "a ta", "the last list stays");
        w.lb.send(server_list(&[E::B(w.b, "tb")]));
        until(&c, "b").await;
        w.stop_all();
    });
}

#[test]
fn failing_backends_without_a_list_fall_back() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let p = policy().subchannel_cache_interval(Duration::from_millis(50));
        let c = w.client(p, json!({}), &updates);
        until(&c, "a").await;
        // The balancer goes away, and then the backend.
        w.lb.refuse.set(true);
        w.lb.end_calls();
        w.stop("a");
        until(&c, "fallback").await;
        w.stop_all();
    });
}

#[test]
fn a_new_balancer_list_starts_a_new_call() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[]));
        let c = w.client(policy(), json!({}), &updates);
        assert_eq!(pick(&c).await, "fallback");
        updates.push(w.update(&[w.lb_addr]));
        until(&c, "a").await;
        // A resolver error keeps the balancers and the list.
        assert_eq!(w.lb.call_count(), 1);
        w.stop_all();
    });
}

#[test]
fn balancer_settings_and_config_changes() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let made = Rc::new(Cell::new(0));
        let counted = made.clone();
        let p = policy()
            .call_timeout(Duration::from_secs(60))
            .subchannel_cache_interval(Duration::from_millis(50))
            .balancer_endpoint_with(move |b| {
                counted.set(counted.get() + 1);
                Endpoint::from_shared(format!("http://{}", b.address)).unwrap()
            });
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(p, json!({}), &updates);
        until(&c, "a").await;
        assert_eq!(made.get(), 1);
        // A resolver error keeps the balancer call and the list.
        updates.push_result(Err(Status::unavailable("dns down")));
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(pick(&c).await, "a ta");
        assert_eq!(w.lb.call_count(), 1);
        // A service config that names another service starts a new call.
        let config = r#"{"loadBalancingConfig": [{"grpclb": {"serviceName": "renamed"}}]}"#;
        updates.push(w.update(&[w.lb_addr]).with_service_config(config));
        for _ in 0..200 {
            if w.lb.names().iter().any(|n| n == "renamed") {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(w.lb.names(), ["service.example.com", "renamed"]);
        // A backend that leaves the list is let go after the cache interval.
        w.lb.send(server_list(&[E::B(w.b, "tb")]));
        until(&c, "b").await;
        rt::sleep(Duration::from_millis(200)).await;
        assert_eq!(pick(&c).await, "b tb");
        w.stop_all();
    });
}

#[test]
fn a_refusing_balancer_is_asked_again_with_backoff() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        w.lb.refuse.set(true);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        // Refused before any list: fallback at once.
        assert_eq!(pick(&c).await, "fallback");
        // The calls after 1 s and 2.6 s (give or take 20%) are refused too;
        // the one after that gets the list.
        rt::sleep(Duration::from_millis(1500)).await;
        w.lb.refuse.set(false);
        until(&c, "a").await;
        assert_eq!(pick(&c).await, "a ta");
        w.stop_all();
    });
}

#[test]
fn balancers_come_from_dns_srv_records() {
    use grpc_compio::client::resolver::ResolverRegistry;

    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        // gRFC A5: `_grpclb._tcp.<host>` names the balancer; the host's own
        // address is the fallback backend.
        let dns = dns::FakeDns::start().await;
        dns.ip("svc.test", w.fallback.ip())
            .srv("_grpclb._tcp.svc.test", "lb.test", w.lb_addr.port())
            .ip("lb.test", w.lb_addr.ip());
        let mut registry = Registry::default();
        registry.register(policy());
        let policy = Policy::from_json_with(&registry, r#"[{"grpclb": {}}]"#).unwrap();
        let target = format!("dns://{}/svc.test:{}", dns.addr(), w.fallback.port());
        let channel =
            Channel::from_target_with(&target, &ResolverRegistry::default(), policy, |e| {
                e.dns_srv_queries(true)
            })
            .unwrap();
        let c = Client::new(channel);
        until(&c, "a").await;
        assert_eq!(pick(&c).await, "a ta");
        // Without SRV queries, no balancer: the host's address, in fallback.
        let policy = Policy::from_json_with(&registry, r#"[{"grpclb": {}}]"#).unwrap();
        let channel =
            Channel::from_target_with(&target, &ResolverRegistry::default(), policy, |e| e)
                .unwrap();
        assert_eq!(pick(&Client::new(channel)).await, "fallback");
        w.stop_all();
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
fn the_balancer_channel_takes_the_child_channel_config() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![initial(None), server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let (parent, child) = (Paths::default(), Paths::default());
        let children = ChildChannelConfig::new().configure({
            let child = child.clone();
            move |e| e.observer(child.clone())
        });
        let template = Endpoint::from_static("http://service.example.com")
            .observer(parent.clone())
            .child_channel_config(children);
        let c = w.client_on(template, policy(), json!({}), &updates);
        until(&c, "a").await;
        // The balancer call went on the child channel, with its observer;
        // the parent saw only its own calls.
        assert_eq!(child.seen(), ["/grpc.lb.v1.LoadBalancer/BalanceLoad"]);
        let parent = parent.seen();
        assert!(!parent.is_empty());
        assert!(
            parent.iter().all(|p| !p.starts_with("/grpc.lb.v1")),
            "{parent:?}"
        );
        w.stop_all();
    });
}
