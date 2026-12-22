//! The load-balancing policies from service config, end to end: ring_hash,
//! least_request, weighted_round_robin fed by ORCA trailers, outlier_detection
//! and random_subsetting, against several servers.

use crate::common;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use common::Trigger;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::metrics::TestRecorder;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// How a backend behaves.
#[derive(Clone, Default)]
struct Behaviour {
    /// Fail every call with `Unavailable`.
    fail: bool,
    /// Fail every second call with `Unavailable`.
    fail_half: bool,
    /// Hold each call this long.
    delay: Option<Duration>,
    /// Send an ORCA report with this qps and CPU utilization.
    orca: Option<(f64, f64)>,
}

/// Answers with its own id.
#[derive(Clone)]
struct Who {
    id: i64,
    how: Behaviour,
    calls: Rc<Cell<usize>>,
}

impl NamedService for Who {
    const NAME: &'static str = "test.Who";
}

/// An `OrcaLoadReport` with `cpu_utilization` (field 1) and
/// `rps_fractional` (field 6).
fn orca_report(qps: f64, cpu: f64) -> Vec<u8> {
    let mut out = vec![1 << 3 | 1];
    out.extend_from_slice(&cpu.to_le_bytes());
    out.push(6 << 3 | 1);
    out.extend_from_slice(&qps.to_le_bytes());
    out
}

impl Service for Who {
    async fn call(&self, call: Call) -> Status {
        let me = self.clone();
        Grpc::new(Codec::default())
            .unary(call, move |_req| async move {
                me.calls.set(me.calls.get() + 1);
                if let Some(delay) = me.how.delay {
                    rt::sleep(delay).await;
                }
                if me.how.fail || (me.how.fail_half && me.calls.get().is_multiple_of(2)) {
                    return Err(Status::unavailable("this backend fails"));
                }
                let mut resp = Response::new(Num { value: me.id });
                if let Some((qps, cpu)) = me.how.orca {
                    let mut trailers = MetadataMap::new();
                    trailers.insert_bin(
                        "endpoint-load-metrics-bin",
                        MetadataValue::from_bytes(&orca_report(qps, cpu)),
                    );
                    resp.set_trailers(trailers);
                }
                Ok(resp)
            })
            .await
    }
}

struct TestServer {
    addr: SocketAddr,
    calls: Rc<Cell<usize>>,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl TestServer {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }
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

async fn backend_with(id: i64, how: Behaviour) -> TestServer {
    let listener = Listener::bind(listen_addr(id), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let calls = Rc::new(Cell::new(0));
    let mut server = Server::builder();
    let serving = spawn_on(
        addr,
        server
            .add_service(Who {
                id,
                how,
                calls: calls.clone(),
            })
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    TestServer {
        addr,
        calls,
        stop,
        serving,
    }
}

async fn backends(n: i64) -> Vec<TestServer> {
    let mut out = Vec::new();
    for id in 1..=n {
        out.push(backend_with(id, Behaviour::default()).await);
    }
    out
}

/// A channel over `servers` with the policy of `config` (a
/// `loadBalancingConfig` list).
fn channel(servers: &[TestServer], config: &str) -> Channel {
    let policy = Policy::from_json(config).unwrap();
    Channel::balance_with(
        Endpoint::from_static("http://backends:50051"),
        StaticResolver::new(servers.iter().map(|s| s.addr)),
        policy,
    )
}

async fn who_with(c: &Client<Channel>, req: Request<Num>) -> Result<i64, Status> {
    let resp = c.unary(req, "/test.Who/Who", Codec::default()).await?;
    Ok(resp.into_inner().value)
}

async fn who(c: &Client<Channel>) -> Result<i64, Status> {
    who_with(c, Request::new(Num { value: 0 })).await
}

/// Makes `n` calls; how many each backend answered (failures as 0).
async fn spread(c: &Client<Channel>, n: usize) -> BTreeMap<i64, usize> {
    let mut counts = BTreeMap::new();
    for _ in 0..n {
        *counts.entry(who(c).await.unwrap_or(0)).or_default() += 1;
    }
    counts
}

async fn stop(channel: Channel, servers: Vec<TestServer>) {
    channel.close();
    for s in servers {
        s.shutdown().await;
    }
}

#[test]
fn ring_hash_sends_each_key_to_one_backend() {
    rt::test(|| async {
        let servers = backends(3).await;
        let channel = channel(
            &servers,
            r#"[{"ring_hash_experimental": {"requestHashHeader": "x-user"}}]"#,
        );
        let c = Client::new(channel.clone());
        let mut owners = BTreeSet::new();
        for user in 0..30 {
            let mut first = None;
            for _ in 0..4 {
                let mut req = Request::new(Num { value: 0 });
                req.metadata_mut()
                    .insert("x-user", format!("user-{user}").parse().unwrap());
                let id = who_with(&c, req).await.unwrap();
                assert_eq!(*first.get_or_insert(id), id, "user-{user} moved");
            }
            owners.insert(first.unwrap());
        }
        assert_eq!(owners.len(), 3, "keys spread over every backend");
        stop(channel, servers).await;
    });
}

#[test]
fn ring_hash_connects_only_what_calls_need() {
    rt::test(|| async {
        let servers = backends(3).await;
        let channel = channel(
            &servers,
            r#"[{"ring_hash_experimental": {"requestHashHeader": "x-user"}}]"#,
        );
        let c = Client::new(channel.clone());
        let mut req = Request::new(Num { value: 0 });
        req.metadata_mut().insert("x-user", "one".parse().unwrap());
        let id = who_with(&c, req).await.unwrap();
        // Only the backend that owns the key took calls.
        for (i, s) in servers.iter().enumerate() {
            let want = usize::from(i as i64 + 1 == id);
            assert_eq!(s.calls.get(), want, "backend {}", i + 1);
        }
        stop(channel, servers).await;
    });
}

#[test]
fn least_request_spreads_calls_in_flight() {
    rt::test(|| async {
        let mut servers = Vec::new();
        for id in 1..=3 {
            let how = Behaviour {
                delay: Some(Duration::from_millis(200)),
                ..Behaviour::default()
            };
            servers.push(backend_with(id, how).await);
        }
        let channel = channel(
            &servers,
            r#"[{"least_request_experimental": {"choiceCount": 10}}]"#,
        );
        let c = Client::new(channel.clone());
        // Connect everything first.
        channel.ready().await.unwrap();
        while spread(&c, 3).await.len() < 3 {}
        let calls: Vec<_> = (0..9)
            .map(|_| {
                let c = c.clone();
                rt::spawn(async move { who(&c).await.unwrap() })
            })
            .collect();
        let mut counts = BTreeMap::<i64, usize>::new();
        for call in calls {
            *counts.entry(call.await.unwrap()).or_default() += 1;
        }
        // Each call goes where the fewest are in flight.
        assert_eq!(counts.len(), 3, "{counts:?}");
        // Mostly 3 each; a pick that samples none of the least busy (choiceCount
        // draws with replacement) can put one more on another, which twice in
        // a row is rare, so the bound allows two.
        assert!(counts.values().all(|&n| (1..=5).contains(&n)), "{counts:?}");
        stop(channel, servers).await;
    });
}

#[test]
fn weighted_round_robin_follows_orca_reports() {
    rt::test(|| async {
        let light = Behaviour {
            orca: Some((100.0, 1.0)),
            ..Behaviour::default()
        };
        let heavy = Behaviour {
            orca: Some((300.0, 1.0)),
            ..Behaviour::default()
        };
        let servers = vec![backend_with(1, light).await, backend_with(2, heavy).await];
        let channel = channel(
            &servers,
            r#"[{"weighted_round_robin": {"blackoutPeriod": "0s", "weightUpdatePeriod": "0.1s"}}]"#,
        );
        let c = Client::new(channel.clone());
        // Even until the reports count.
        while spread(&c, 4).await.len() < 2 {}
        rt::sleep(Duration::from_millis(300)).await;
        let counts = spread(&c, 400).await;
        // qps / utilization: 100 and 300.
        let ratio = counts[&2] as f64 / counts[&1] as f64;
        assert!((2.5..3.5).contains(&ratio), "{counts:?}");
        stop(channel, servers).await;
    });
}

#[test]
fn outlier_detection_ejects_a_failing_backend() {
    rt::test(|| async {
        let mut servers = backends(3).await;
        let failing = Behaviour {
            fail: true,
            ..Behaviour::default()
        };
        servers.push(backend_with(4, failing).await);
        let channel = channel(
            &servers,
            r#"[{"outlier_detection_experimental": {
                "interval": "1s", "baseEjectionTime": "30s", "maxEjectionPercent": 50,
                "failurePercentageEjection": {"threshold": 50, "enforcementPercentage": 100,
                    "minimumHosts": 3, "requestVolume": 5},
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        let c = Client::new(channel.clone());
        // Calls fail on backend 4 until it is ejected; then every call works.
        let mut streak = 0;
        let mut failed = 0;
        let give_up = rt::now() + Duration::from_secs(60);
        while rt::now() < give_up {
            match who(&c).await {
                Ok(_) => streak += 1,
                Err(status) => {
                    assert_eq!(status.message(), "this backend fails");
                    failed += 1;
                    streak = 0;
                }
            }
            if streak == 60 {
                break;
            }
        }
        assert_eq!(streak, 60, "backend 4 was never ejected");
        assert!(failed > 0);
        let seen = servers[3].calls.get();
        let after = spread(&c, 30).await;
        assert_eq!(
            after.keys().copied().collect::<Vec<_>>(),
            [1, 2, 3],
            "{after:?}"
        );
        assert_eq!(servers[3].calls.get(), seen);
        stop(channel, servers).await;
    });
}

#[test]
fn outlier_detection_ejects_by_success_rate() {
    rt::test(|| async {
        let mut servers = backends(4).await;
        let flaky = Behaviour {
            fail_half: true,
            ..Behaviour::default()
        };
        servers.push(backend_with(5, flaky).await);
        // Four servers never fail and one fails half its calls: success
        // rates 1, 1, 1, 1 and 0.5 have mean 0.9 and deviation 0.2, so with
        // a factor of 1 (1000) the bar is 0.7 and server 5 is under it. The
        // 1 s interval leaves room for the 10 calls per host a sweep needs,
        // even in slow builds (ThreadSanitizer).
        let channel = channel(
            &servers,
            r#"[{"outlier_detection_experimental": {
                "interval": "1s", "baseEjectionTime": "30s", "maxEjectionPercent": 50,
                "successRateEjection": {"stdevFactor": 1000, "enforcementPercentage": 100,
                    "minimumHosts": 5, "requestVolume": 10},
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        let c = Client::new(channel.clone());
        let mut streak = 0;
        let give_up = rt::now() + Duration::from_secs(60);
        while rt::now() < give_up {
            match who(&c).await {
                Ok(_) => streak += 1,
                Err(status) => {
                    assert_eq!(status.message(), "this backend fails");
                    streak = 0;
                }
            }
            if streak == 100 {
                break;
            }
        }
        assert_eq!(streak, 100, "backend 5 was never ejected");
        let seen = servers[4].calls.get();
        let after = spread(&c, 40).await;
        assert_eq!(
            after.keys().copied().collect::<Vec<_>>(),
            [1, 2, 3, 4],
            "{after:?}"
        );
        assert_eq!(servers[4].calls.get(), seen);
        stop(channel, servers).await;
    });
}

#[test]
fn random_subsetting_uses_a_subset() {
    rt::test(|| async {
        let servers = backends(5).await;
        let channel = channel(
            &servers,
            r#"[{"random_subsetting_experimental": {"subsetSize": 2,
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        let c = Client::new(channel.clone());
        // Round robin sends calls only to the subset's ready backends: wait
        // until both are up, or a slow second connection leaves every call
        // to the first.
        while spread(&c, 2).await.len() < 2 {}
        let counts = spread(&c, 40).await;
        assert_eq!(counts.len(), 2, "{counts:?}");
        assert!(!counts.contains_key(&0), "{counts:?}");
        assert!(counts.values().all(|&n| n == 20), "{counts:?}");
        let untouched = servers.iter().filter(|s| s.calls.get() == 0).count();
        assert_eq!(untouched, 3);
        stop(channel, servers).await;
    });
}

#[test]
fn service_config_chooses_the_policy() {
    rt::test(|| async {
        let servers = backends(2).await;
        let config = r#"{"loadBalancingPolicy": "round_robin"}"#.parse::<ServiceConfig>().unwrap();
        let policy = Policy::from_service_config(&config).unwrap();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://backends:50051"),
            StaticResolver::new(servers.iter().map(|s| s.addr)),
            policy,
        );
        let c = Client::new(channel.clone());
        while spread(&c, 2).await.len() < 2 {}
        let counts = spread(&c, 20).await;
        assert_eq!(counts, BTreeMap::from([(1, 10), (2, 10)]));
        // An invalid config of a known policy is an error.
        let err = Policy::from_json(r#"[{"least_request_experimental": {"choiceCount": 1}}]"#)
            .unwrap_err();
        assert_eq!(err.field_errors().count(), 1);
        stop(channel, servers).await;
    });
}

/// A channel over `servers` with the policy of `config`, its policies
/// recording gRFC A78's metrics into `recorder`.
fn channel_recording(
    servers: &[SocketAddr],
    config: &str,
    recorder: &Arc<TestRecorder>,
) -> Channel {
    let policy = Policy::from_json(config).unwrap();
    Channel::balance_with(
        Endpoint::from_static("http://backends:50051")
            .metrics_recorder(recorder.clone())
            .metrics_target("static:///backends"),
        StaticResolver::new(servers.iter().copied()),
        policy,
    )
}

/// Waits until `recorder` has a total of at least `at_least` for `name`.
async fn recorded(recorder: &TestRecorder, name: &str, at_least: f64) {
    for _ in 0..500 {
        if recorder.sum(name) >= at_least {
            return;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "{name}: {} recorded, waited for {at_least}",
        recorder.sum(name)
    );
}

#[test]
fn pick_first_and_subchannels_record_connection_attempts() {
    rt::test(|| async {
        // A backend that has gone away, then one that answers.
        let gone = backend_with(1, Behaviour::default()).await;
        let gone_addr = gone.addr;
        gone.shutdown().await;
        let live = backend_with(2, Behaviour::default()).await;
        let recorder = Arc::new(TestRecorder::default());
        let channel = channel_recording(
            &[gone_addr, live.addr],
            r#"[{"pick_first": {}}]"#,
            &recorder,
        );
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await.unwrap(), 2);
        assert_eq!(
            recorder.sum("grpc.lb.pick_first.connection_attempts_failed"),
            1.0
        );
        assert_eq!(
            recorder.sum("grpc.lb.pick_first.connection_attempts_succeeded"),
            1.0
        );
        assert_eq!(recorder.sum("grpc.lb.pick_first.disconnections"), 0.0);
        // The subchannels count the same (gRFC A94), with their optional
        // labels: no backend service or locality outside xDS.
        assert_eq!(
            recorder.sum("grpc.subchannel.connection_attempts_failed"),
            1.0
        );
        assert_eq!(
            recorder.sum("grpc.subchannel.connection_attempts_succeeded"),
            1.0
        );
        // The selected backend goes away.
        live.shutdown().await;
        recorded(&recorder, "grpc.lb.pick_first.disconnections", 1.0).await;
        recorded(&recorder, "grpc.subchannel.disconnections", 1.0).await;
        // One connection opened and closed: none open now.
        assert_eq!(recorder.sum("grpc.subchannel.open_connections"), 0.0);
        assert_eq!(recorder.of("grpc.subchannel.open_connections").len(), 2);
        // The TCP metrics (gRFC A80) have no target: not checked here.
        let records = recorder
            .take()
            .into_iter()
            .filter(|r| !r.name.starts_with("grpc.tcp."));
        for r in records {
            assert_eq!(r.labels, ["static:///backends"], "{r:?}");
            match r.name {
                "grpc.subchannel.disconnections" => {
                    // The server said GOAWAY as it shut down.
                    assert_eq!(r.optional_labels, ["", "", "GOAWAY NO_ERROR"], "{r:?}");
                }
                "grpc.subchannel.open_connections" => {
                    // Plaintext.
                    assert_eq!(r.optional_labels, ["none", "", ""], "{r:?}");
                }
                name if name.starts_with("grpc.subchannel.") => {
                    assert_eq!(r.optional_labels, ["", ""], "{r:?}");
                }
                _ => assert!(r.optional_labels.is_empty(), "{r:?}"),
            }
        }
        channel.close();
    });
}

#[test]
fn weighted_round_robin_records_its_scheduler_updates() {
    rt::test(|| async {
        let light = Behaviour {
            orca: Some((100.0, 1.0)),
            ..Behaviour::default()
        };
        let heavy = Behaviour {
            orca: Some((300.0, 1.0)),
            ..Behaviour::default()
        };
        let servers = vec![backend_with(1, light).await, backend_with(2, heavy).await];
        let addrs: Vec<SocketAddr> = servers.iter().map(|s| s.addr).collect();
        let recorder = Arc::new(TestRecorder::default());
        let channel = channel_recording(
            &addrs,
            r#"[{"weighted_round_robin": {"blackoutPeriod": "0s", "weightUpdatePeriod": "0.1s"}}]"#,
            &recorder,
        );
        let c = Client::new(channel.clone());
        // Before any report: round_robin, every weight unusable.
        while spread(&c, 4).await.len() < 2 {}
        assert!(recorder.sum("grpc.lb.wrr.rr_fallback") >= 1.0);
        assert!(recorder.sum("grpc.lb.wrr.endpoint_weight_not_yet_usable") >= 1.0);
        rt::sleep(Duration::from_millis(300)).await;
        // Then the weights from the reports.
        let weights: BTreeSet<u64> = recorder
            .of("grpc.lb.wrr.endpoint_weights")
            .iter()
            .map(|r| r.value as u64)
            .collect();
        assert!(
            weights.contains(&100) && weights.contains(&300),
            "{weights:?}"
        );
        assert_eq!(recorder.sum("grpc.lb.wrr.endpoint_weight_stale"), 0.0);
        // The subchannels record too (gRFC A94): only WRR's here.
        let wrr = recorder
            .take()
            .into_iter()
            .filter(|r| r.name.starts_with("grpc.lb.wrr."));
        for r in wrr {
            assert_eq!(r.labels, ["static:///backends"], "{r:?}");
            // Not under weighted_target or cds: no locality or backend
            // service.
            assert_eq!(r.optional_labels, ["", ""], "{r:?}");
        }
        stop(channel, servers).await;
    });
}

/// Endpoint 1 takes TCP connections but never speaks HTTP/2, so a dial
/// there stays in flight; endpoint 2 answers. Once pick_first selects 2
/// (after its connection attempt delay), it stops the dial to 1 (gRFC A61,
/// as gRPC C++): that socket closes at once, not at the connect timeout
/// (#157).
#[test]
fn pick_first_stops_the_other_attempts_once_one_connects() {
    use tokio::io::AsyncReadExt;
    rt::test(|| async {
        let mute = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let mute_addr = mute.local_addr().unwrap();
        let closed: Rc<Cell<Option<std::time::Instant>>> = Rc::default();
        let held = rt::spawn({
            let closed = closed.clone();
            async move {
                let (mut stream, _) = mute.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                // The client's preface and SETTINGS, then its close.
                while stream.read(&mut buf).await.is_ok_and(|n| n > 0) {}
                closed.set(Some(rt::now()));
            }
        });
        let live = backend_with(2, Behaviour::default()).await;
        let channel = channel_recording(
            &[mute_addr, live.addr],
            r#"[{"pick_first": {}}]"#,
            &Arc::new(TestRecorder::default()),
        );
        let c = Client::new(channel.clone());
        assert_eq!(who(&c).await.unwrap(), 2);
        let selected = rt::now();
        rt::timeout(Duration::from_secs(5), held)
            .await
            .expect("the dial to the mute endpoint still runs")
            .unwrap();
        let after = closed.get().unwrap() - selected;
        assert!(
            after < Duration::from_secs(2),
            "closed {after:?} after the selection"
        );
        channel.close();
        live.shutdown().await;
    });
}
