//! The load-balancing cases: lb_*, lb policies and grpclb.

#[allow(clippy::wildcard_imports)]
use super::*;
use grpc_compio::client::__internal::WithRegistry;

/// Makes the clients of a run, all recording into one provider under one
/// target.
pub(super) struct Wrap {
    pub(super) provider: Arc<dyn MeterProvider + Send + Sync>,
    pub(super) target: String,
}

impl Wrap {
    pub(super) fn client(&self, channel: Channel) -> Client {
        TestServiceClient::new(
            channel.observer(OtelObserver::client(&*self.provider, self.target.clone())),
        )
    }
}

// Load balancing across several servers. Not in gRPC's interop test
// descriptions, which run against one server: these take every server's
// address in --server_addresses (host:port, comma-separated, any of them
// may be down) and check which server answered each call by the address
// the call's connection went to.

/// The addresses of --server_addresses.
pub(super) fn lb_addresses(flags: &Flags) -> Result<Vec<SocketAddr>, String> {
    let list = flags.str("server_addresses", "");
    let mut out = Vec::new();
    for item in list.split(',').filter(|s| !s.is_empty()) {
        let addr = item
            .to_socket_addrs()
            .map_err(|e| format!("bad --server_addresses entry {item}: {e}"))?
            .next()
            .ok_or_else(|| format!("{item} has no address"))?;
        out.push(addr);
    }
    ensure!(!out.is_empty(), "--server_addresses is empty");
    Ok(out)
}

/// Which server answered `n` empty unary calls, as a count per address.
pub(super) async fn lb_spread(
    c: &TestServiceClient<Channel>,
    n: usize,
) -> Result<BTreeMap<SocketAddr, usize>, String> {
    let mut counts = BTreeMap::new();
    for _ in 0..n {
        let mut request = Request::new(simple(1, 1));
        request.set_wait_for_ready(true);
        let response = c.unary_call(request).await.map_err(err)?;
        let addr = response
            .remote_addr()
            .ok_or("the response has no remote address")?;
        *counts.entry(addr).or_default() += 1;
    }
    Ok(counts)
}

/// lb_pick_first: every call goes to the first address that is up.
/// lb_round_robin and lb_service_config (round_robin chosen by a service
/// config's loadBalancingConfig): after every server is ready, calls take
/// the servers that are up in turn, exactly evenly.
pub(super) async fn lb_case(flags: &Flags, case: &str) -> CaseResult {
    let addrs = lb_addresses(flags)?;
    let policy = match case {
        "lb_pick_first" => Policy::PickFirst,
        "lb_round_robin" => Policy::RoundRobin,
        _ => {
            let config = r#"{"loadBalancingConfig": [{"round_robin": {}}]}"#
                .parse::<ServiceConfig>()
                .map_err(|e| e.to_string())?;
            Policy::from_service_config(&config).map_err(|e| e.to_string())?
        }
    };
    let live: Vec<SocketAddr> = addrs
        .iter()
        .copied()
        .filter(|a| std::net::TcpStream::connect_timeout(a, Duration::from_secs(1)).is_ok())
        .collect();
    ensure!(!live.is_empty(), "no server in --server_addresses is up");
    let channel = Channel::balance_with(
        Endpoint::from_static("http://lb-interop"),
        StaticResolver::new(addrs.clone()),
        policy,
    );
    let c = TestServiceClient::new(channel);
    if case == "lb_pick_first" {
        let counts = lb_spread(&c, 20).await?;
        ensure!(
            counts.keys().eq([&live[0]]),
            "pick_first spread calls as {counts:?}, not all to {}",
            live[0]
        );
        return Ok(());
    }
    // Until every live server has answered: all are connected.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let seen = lb_spread(&c, live.len()).await?;
        if seen.len() == live.len() {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "only {seen:?} answered of {live:?}"
        );
        compio::time::sleep(Duration::from_millis(20)).await;
    }
    let rounds = 10;
    let counts = lb_spread(&c, rounds * live.len()).await?;
    ensure!(
        counts.len() == live.len() && counts.values().all(|&n| n == rounds),
        "round_robin spread {} calls as {counts:?} over {live:?}",
        rounds * live.len()
    );
    Ok(())
}

// The 0.5 policies, each chosen by a service config's loadBalancingConfig:
//
// - lb_least_request: a call held open on one server makes least_request
//   (choiceCount 3) send later calls mostly elsewhere.
// - lb_ring_hash: with requestHashHeader (gRFC A76), every call with the
//   same key reaches the same server, and different keys reach several.
// - lb_weighted_round_robin: per-call ORCA reports with the same
//   utilization; servers reporting 3x the qps (grpc-compio's interop server
//   with --orca_per_query_qps) get about 3x the calls.
// - lb_outlier_detection: one server fails every call (grpc-compio's interop
//   server with --default_rpc_behavior=error-code-14); outlier_detection
//   (failure percentage) ejects it, and calls then all succeed.

/// The channel for `--server_addresses` with the policy of `config`, the
/// JSON of a `loadBalancingConfig` list.
pub(super) fn lb_policy_client(
    addrs: &[SocketAddr],
    config: &str,
) -> Result<TestServiceClient<Channel>, String> {
    let config = format!(r#"{{"loadBalancingConfig": {config}}}"#)
        .parse::<ServiceConfig>()
        .map_err(|e| e.to_string())?;
    let policy = Policy::from_service_config(&config).map_err(|e| e.to_string())?;
    Ok(TestServiceClient::new(Channel::balance_with(
        Endpoint::from_static("http://lb-interop"),
        StaticResolver::new(addrs.to_vec()),
        policy,
    )))
}

/// The servers in `addrs` that accept connections.
pub(super) fn lb_live(addrs: &[SocketAddr]) -> Vec<SocketAddr> {
    addrs
        .iter()
        .copied()
        .filter(|a| std::net::TcpStream::connect_timeout(a, Duration::from_secs(1)).is_ok())
        .collect()
}

/// Which server answered `request`, made fresh for each of `n` calls; a
/// failed call counts under `None`.
pub(super) async fn lb_count(
    c: &TestServiceClient<Channel>,
    n: usize,
    request: impl Fn() -> Request<SimpleRequest>,
) -> BTreeMap<Option<SocketAddr>, usize> {
    let mut counts = BTreeMap::new();
    for _ in 0..n {
        let addr = match c.unary_call(request()).await {
            Ok(response) => response.remote_addr(),
            Err(_) => None,
        };
        *counts.entry(addr).or_default() += 1;
    }
    counts
}

/// Calls until every server in `live` has answered one (10 s at most).
pub(super) async fn lb_warm_up(
    c: &TestServiceClient<Channel>,
    live: &[SocketAddr],
    request: impl Fn() -> Request<SimpleRequest>,
) -> CaseResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < live.len() {
        ensure!(
            Instant::now() < deadline,
            "only {seen:?} answered of {live:?}"
        );
        seen.extend(
            lb_count(c, live.len(), &request)
                .await
                .into_keys()
                .flatten(),
        );
    }
    Ok(())
}

pub(super) fn lb_request() -> Request<SimpleRequest> {
    let mut request = Request::new(simple(1, 1));
    request.set_wait_for_ready(true);
    request
}

pub(super) async fn lb_policy_case(flags: &Flags, case: &str) -> CaseResult {
    let addrs = lb_addresses(flags)?;
    let live = lb_live(&addrs);
    ensure!(live.len() >= 2, "need two servers up, have {live:?}");
    match case {
        "lb_least_request" => {
            let c = lb_policy_client(
                &addrs,
                r#"[{"least_request_experimental": {"choiceCount": 3}}]"#,
            )?;
            lb_warm_up(&c, &live, lb_request).await?;
            // A call the server holds for a minute after its first response.
            let mut held = Request::new(StreamingOutputCallRequest {
                response_parameters: vec![
                    ResponseParameters {
                        size: 1,
                        ..Default::default()
                    },
                    ResponseParameters {
                        size: 1,
                        interval_us: 60_000_000,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            });
            held.set_wait_for_ready(true);
            let response = c.streaming_output_call(held).await.map_err(err)?;
            let busy = response.remote_addr().ok_or("no remote address")?;
            let mut stream = response.into_inner();
            stream.message().await.map_err(err)?;
            let n = 30 * live.len();
            let counts = lb_count(&c, n, lb_request).await;
            let to_busy = counts.get(&Some(busy)).copied().unwrap_or(0);
            // round_robin would send it n / live; least_request only picks it
            // when all 3 random choices are it.
            ensure!(
                to_busy * 3 < n / live.len(),
                "the server with a call in flight ({busy}) got {to_busy} of {n}: {counts:?}"
            );
            drop(stream);
        }
        "lb_ring_hash" => {
            let c = lb_policy_client(
                &addrs,
                r#"[{"ring_hash_experimental": {"requestHashHeader": "x-lb-key"}}]"#,
            )?;
            // No warm-up: a call without the key takes any ready server and
            // connects at most one (A76), so keyed calls connect their own.
            let mut owners = std::collections::BTreeSet::new();
            for key in 0..20 {
                let keyed = || {
                    let mut request = lb_request();
                    request.metadata_mut().insert(
                        "x-lb-key",
                        MetadataValue::try_from(format!("key-{key}")).expect("ASCII"),
                    );
                    request
                };
                let counts = lb_count(&c, 5, keyed).await;
                ensure!(
                    counts.len() == 1 && !counts.contains_key(&None),
                    "key-{key} reached {counts:?}, not one server"
                );
                owners.extend(counts.into_keys().flatten());
            }
            ensure!(
                owners.len() >= 2,
                "20 keys all reached {owners:?}: the hash is not used"
            );
        }
        "lb_weighted_round_robin" => {
            let c = lb_policy_client(
                &addrs,
                r#"[{"weighted_round_robin": {"blackoutPeriod": "0s", "weightUpdatePeriod": "0.1s"}}]"#,
            )?;
            let reporting = || {
                let mut request = lb_request();
                request.get_mut().orca_per_query_report = Some(TestOrcaReport {
                    cpu_utilization: 0.5,
                    ..Default::default()
                });
                request
            };
            lb_warm_up(&c, &live, reporting).await?;
            // Every server has reported; let the weights update.
            lb_count(&c, 10 * live.len(), reporting).await;
            compio::time::sleep(Duration::from_millis(500)).await;
            let qps: Vec<f64> = flags
                .str("server_qps", "")
                .split(',')
                .map(|q| q.parse().map_err(|_| format!("bad --server_qps {q}")))
                .collect::<Result<_, _>>()?;
            ensure!(
                qps.len() == live.len(),
                "--server_qps needs one qps per live server ({live:?})"
            );
            let n = 600;
            let counts = lb_count(&c, n, reporting).await;
            let total: f64 = qps.iter().sum();
            for (addr, q) in live.iter().zip(&qps) {
                let got = counts.get(&Some(*addr)).copied().unwrap_or(0) as f64 / n as f64;
                let want = q / total;
                let close = (got - want).abs() < 0.12;
                ensure!(
                    close,
                    "{addr} (qps {q}) got {:.0}% of calls, want about {:.0}%: {counts:?}",
                    got * 100.0,
                    want * 100.0
                );
            }
        }
        "lb_outlier_detection" => {
            let c = lb_policy_client(
                &addrs,
                r#"[{"outlier_detection_experimental": {
                    "interval": "0.5s", "baseEjectionTime": "60s", "maxEjectionPercent": 50,
                    "failurePercentageEjection": {"threshold": 50, "enforcementPercentage": 100,
                                                  "minimumHosts": 2, "requestVolume": 5},
                    "childPolicy": [{"round_robin": {}}]}}]"#,
            )?;
            let mut failures = 0;
            let deadline = Instant::now() + Duration::from_secs(5);
            // Calls until a long enough run succeeds: the failing server is
            // out of the rotation.
            loop {
                let counts = lb_count(&c, 6 * live.len(), lb_request).await;
                let failed = counts.get(&None).copied().unwrap_or(0);
                failures += failed;
                if failed == 0 && failures > 0 {
                    break;
                }
                ensure!(
                    Instant::now() < deadline,
                    "calls still fail after 5 s ({failures} failures): {counts:?}"
                );
                compio::time::sleep(Duration::from_millis(100)).await;
            }
            let counts = lb_count(&c, 10 * live.len(), lb_request).await;
            ensure!(
                !counts.contains_key(&None) && counts.len() == live.len() - 1,
                "after ejection, calls went {counts:?}"
            );
        }
        _ => unreachable!(),
    }
    Ok(())
}

// lb_grpclb (gRFC A26): the grpclb policy against a grpclb balancer
// (grpc-go's interop/fake_grpclb) at --balancer_address, which lists the
// servers of --server_addresses. Calls go to every server, through the
// balancer's list; the balancer is asked about --grpclb_service_name.

/// Hands the channel one update naming the balancer, then nothing more.
pub(super) struct BalancerOnly(Option<grpc_compio::client::__internal::ResolverUpdate>);

impl grpc_compio::client::__internal::NameResolver for BalancerOnly {
    async fn next(&mut self) -> Result<grpc_compio::client::__internal::ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

pub(super) async fn lb_grpclb_case(flags: &Flags) -> CaseResult {
    use grpc_compio::client::__internal::ResolverUpdate;
    use grpc_compio::client::__internal::{GrpclbBalancer, GrpclbBalancers, Registry};
    use grpc_compio_grpclb::GrpclbPolicy;

    let addrs = lb_addresses(flags)?;
    let balancer = flags
        .str("balancer_address", "")
        .to_socket_addrs()
        .map_err(|e| format!("bad --balancer_address: {e}"))?
        .next()
        .ok_or("--balancer_address has no address")?;
    let service = flags.str("grpclb_service_name", "lb-interop");
    let mut registry = Registry::default();
    registry.register(GrpclbPolicy::new(service));
    let policy =
        Policy::from_json_with(&registry, r#"[{"grpclb": {}}]"#).map_err(|e| e.to_string())?;
    let update =
        ResolverUpdate::new([]).with_attribute(GrpclbBalancers::new([GrpclbBalancer::new(
            balancer,
            "lb-interop-balancer",
        )]));
    let channel = Channel::balance_with(
        Endpoint::from_static("http://lb-interop"),
        WithRegistry::new(BalancerOnly(Some(update)), registry),
        policy,
    );
    let c = TestServiceClient::new(channel);
    lb_warm_up(&c, &addrs, lb_request).await?;
    let counts = lb_count(&c, 30 * addrs.len(), lb_request).await;
    ensure!(!counts.contains_key(&None), "failed calls: {counts:?}");
    for addr in &addrs {
        let n = counts.get(&Some(*addr)).copied().unwrap_or(0);
        ensure!(n >= 20, "{addr} took {n} calls: {counts:?}");
    }
    Ok(())
}
