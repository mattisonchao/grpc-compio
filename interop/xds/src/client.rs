//! `xds-interop client`: grpc-compio's xDS interop client, flag-compatible
//! with the xDS interop clients of the other gRPC implementations: it calls
//! `--server` (an `xds:` target) at `--qps` and serves
//! LoadBalancerStatsService on `--stats_port`. With `--cookies`, it keeps
//! the cookie a response sets and sends it on later calls (stateful session
//! affinity, gRFC A55).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::Waker;
use std::time::Duration;

use grpc_compio::channelz::Channelz;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::transport::Server;
use grpc_compio::{Request, Response, Status};
use grpc_compio_channelz::admin::AdminServices;
use grpc_compio_xds::bootstrap::Bootstrap;
use grpc_compio_xds::client::XdsClient;
use grpc_compio_xds::csds::CsdsServer;
use grpc_compio_xds::lb::{self, LoadStore};
use grpc_compio_xds::lrs::LrsClient;
use grpc_compio_xds::resolver::XdsResolver;

use crate::pb;
use pb::load_balancer_stats_service_server::{
    LoadBalancerStatsService, LoadBalancerStatsServiceServer,
};
use pb::test_service_client::TestServiceClient;

/// A `GetClientStats` call waiting for its calls.
struct Waiter {
    remaining: i32,
    by_peer: BTreeMap<String, i32>,
    failures: i32,
    waker: Option<Waker>,
}

#[derive(Default)]
struct Stats {
    waiters: Vec<Rc<RefCell<Waiter>>>,
    /// Per method: calls started, and results by status code.
    accumulated: BTreeMap<String, (i32, BTreeMap<i32, i32>)>,
}

impl Stats {
    fn started(&mut self, method: &str) {
        self.accumulated.entry(method.to_owned()).or_default().0 += 1;
    }

    fn finished(&mut self, method: &str, peer: Result<String, i32>) {
        let code = match &peer {
            Ok(_) => 0,
            Err(c) => *c,
        };
        *self
            .accumulated
            .entry(method.to_owned())
            .or_default()
            .1
            .entry(code)
            .or_default() += 1;
        for w in &self.waiters {
            let mut w = w.borrow_mut();
            if w.remaining <= 0 {
                continue;
            }
            w.remaining -= 1;
            match &peer {
                Ok(p) => *w.by_peer.entry(p.clone()).or_default() += 1,
                Err(_) => w.failures += 1,
            }
            if w.remaining == 0
                && let Some(k) = w.waker.take()
            {
                k.wake();
            }
        }
        self.waiters.retain(|w| w.borrow().remaining > 0);
    }
}

struct StatsService(Rc<RefCell<Stats>>);

impl LoadBalancerStatsService for StatsService {
    async fn get_client_stats(
        &self,
        request: Request<pb::LoadBalancerStatsRequest>,
    ) -> Result<Response<pb::LoadBalancerStatsResponse>, Status> {
        let r = request.into_inner();
        let waiter = Rc::new(RefCell::new(Waiter {
            remaining: r.num_rpcs,
            by_peer: BTreeMap::new(),
            failures: 0,
            waker: None,
        }));
        self.0.borrow_mut().waiters.push(waiter.clone());
        let done = std::future::poll_fn(|cx| {
            let mut w = waiter.borrow_mut();
            if w.remaining <= 0 {
                std::task::Poll::Ready(())
            } else {
                w.waker = Some(cx.waker().clone());
                std::task::Poll::Pending
            }
        });
        let _ = rt::timeout(Duration::from_secs(r.timeout_sec.max(1) as u64), done).await;
        let w = waiter.borrow();
        Ok(Response::new(pb::LoadBalancerStatsResponse {
            rpcs_by_peer: w.by_peer.clone().into_iter().collect(),
            num_failures: w.failures + w.remaining.max(0),
            ..Default::default()
        }))
    }

    async fn get_client_accumulated_stats(
        &self,
        _: Request<pb::LoadBalancerAccumulatedStatsRequest>,
    ) -> Result<Response<pb::LoadBalancerAccumulatedStatsResponse>, Status> {
        let stats = self.0.borrow();
        let stats_per_method = stats
            .accumulated
            .iter()
            .map(|(m, (started, results))| {
                (
                    m.clone(),
                    pb::load_balancer_accumulated_stats_response::MethodStats {
                        rpcs_started: *started,
                        result: results.clone().into_iter().collect(),
                    },
                )
            })
            .collect();
        Ok(Response::new(pb::LoadBalancerAccumulatedStatsResponse {
            stats_per_method,
            ..Default::default()
        }))
    }
}

/// `UnaryCall:key:value,EmptyCall:key:value` → the UnaryCall pairs.
fn unary_metadata(spec: &str) -> Vec<(String, String)> {
    spec.split(',')
        .filter_map(|e| {
            let mut parts = e.splitn(3, ':');
            let (rpc, k, v) = (parts.next()?, parts.next()?, parts.next()?);
            (rpc == "UnaryCall").then(|| (k.to_owned(), v.to_owned()))
        })
        .collect()
}

pub(crate) async fn run(a: &BTreeMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
    let target = crate::need(a, "server").to_owned();
    let stats_port: u16 = a.get("stats_port").map_or(Ok(8081), |p| p.parse())?;
    let qps: u64 = a.get("qps").map_or(Ok(1), |q| q.parse())?;
    let metadata = unary_metadata(a.get("metadata").map_or("", String::as_str));
    // `--cookies`: keep the session cookie a response sets and send it on
    // later calls, as a browser would (stateful session affinity, gRFC A55).
    let jar: Option<Rc<RefCell<Option<String>>>> = a.contains_key("cookies").then(Rc::default);

    let client = XdsClient::new(Bootstrap::from_env()?);
    let loads = Rc::new(LoadStore::default());
    let _lrs = LrsClient::start(&client, loads.clone());
    // `--secure_mode=true`: the endpoints take the TLS of their clusters
    // (gRFC A29), as the other implementations' interop clients.
    let secure = a.get("secure_mode").is_some_and(|v| v == "true");
    let resolver = XdsResolver::new(&client, &target)?.xds_credentials(secure);
    // Routes to a route lookup (RLS) cluster specifier plugin need the
    // rls_experimental policy, which subscribes the clusters RLS names.
    let mut registry = lb::registry(loads);
    let host = target.rsplit('/').next().unwrap_or(&target);
    registry.register(lb::rls_policy(resolver.dynamic_clusters(), host));
    let channel = Channel::balanced(Endpoint::from_static("http://xds.invalid"), resolver)
        .registry(registry)
        .build();
    let test = TestServiceClient::new(channel);

    let stats = Rc::new(RefCell::new(Stats::default()));
    let addr: SocketAddr = format!("0.0.0.0:{stats_port}").parse()?;
    let serving = rt::spawn(
        // As the other implementations' clients: the admin services (channelz
        // and CSDS) on the stats port too.
        AdminServices::new(&Channelz::new())
            .with(CsdsServer::new([client.clone()]))
            .add_to(Server::builder())
            .add_service(LoadBalancerStatsServiceServer::new(StatsService(
                stats.clone(),
            )))
            .serve(addr),
    );

    let period = Duration::from_micros(1_000_000 / qps.max(1));
    let mut next = rt::now();
    loop {
        next += period;
        rt::sleep_until(next).await;
        let test = test.clone();
        let stats = stats.clone();
        let metadata = metadata.clone();
        let jar = jar.clone();
        rt::spawn(async move {
            stats.borrow_mut().started("UNARY_CALL");
            let mut req = Request::new(pb::SimpleRequest {
                fill_server_id: true,
                ..Default::default()
            });
            for (k, v) in &metadata {
                if let (Ok(k), Ok(v)) = (
                    grpc_compio::metadata::MetadataKey::from_bytes(k.as_bytes()),
                    MetadataValue::try_from(v.as_str()),
                ) {
                    req.metadata_mut().insert(k, v);
                }
            }
            if let Some(cookie) = jar.as_ref().and_then(|j| j.borrow().clone())
                && let Ok(v) = MetadataValue::try_from(cookie.as_str())
            {
                req.metadata_mut().insert("cookie", v);
            }
            let outcome = match test.unary_call(req).await {
                Ok(r) => {
                    if let Some(jar) = &jar
                        && let Some(set) =
                            r.metadata().get("set-cookie").and_then(|v| v.to_str().ok())
                    {
                        // The `name=value` part; its attributes stay here.
                        let pair = set.split(';').next().unwrap_or(set).trim();
                        *jar.borrow_mut() = Some(pair.to_owned());
                    }
                    let host = r
                        .metadata()
                        .get("hostname")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let body = r.into_inner();
                    Ok(host.unwrap_or(if body.hostname.is_empty() {
                        body.server_id
                    } else {
                        body.hostname
                    }))
                }
                Err(s) => Err(s.code() as i32),
            };
            stats.borrow_mut().finished("UNARY_CALL", outcome);
        })
        .detach();
        let _ = &serving;
    }
}
