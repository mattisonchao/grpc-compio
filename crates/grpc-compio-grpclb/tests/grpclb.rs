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
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_core::Stream;
use grpc_compio::client::__internal::WithRegistry;
use grpc_compio::client::__internal::{GrpclbBalancer, GrpclbBalancers, Registry};
use grpc_compio::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use grpc_compio::client::lb::Policy;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::codec::Streaming;
use grpc_compio::server::{Call, Grpc, Listener, ListenerOptions, NamedService, Server, Service};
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

/// An address nothing listens on (see `rt::nothing_listens`).
async fn closed_port() -> SocketAddr {
    rt::nothing_listens()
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
        rt::spawn(router.listener(l).serve_with_shutdown(stop.clone().wait())).detach();
        let mut stops = vec![("lb", stop)];
        let mut addrs = Vec::new();
        for name in ["a", "b", "fallback"] {
            let (l, addr) = listener().await;
            let stop = Stop::default();
            let router = Server::builder().add_service(Backend(name));
            rt::spawn(router.listener(l).serve_with_shutdown(stop.clone().wait())).detach();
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
        let mut registry = Registry::default();
        registry.register(policy);
        let list = json!([{ "grpclb": config }]);
        let policy = Policy::from_json_with(&registry, &list.to_string()).unwrap();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://service.example.com"),
            WithRegistry::new(updates.clone(), registry),
            policy,
        );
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

#[path = "grpclb/balancers.rs"]
mod balancers;
#[path = "grpclb/fallback.rs"]
mod fallback;
#[path = "grpclb/picks.rs"]
mod picks;
