//! grpc-compio's interop client: runs one case of gRPC's interop test
//! descriptions against a server and exits non-zero if it fails.
//!
//! ```text
//! interop-client --server_host=localhost --server_port=10000 --test_case=large_unary
//! ```
//!
//! The lb_* cases take every server in `--server_addresses` instead:
//!
//! ```text
//! interop-client --server_addresses=localhost:10001,localhost:10002 --test_case=lb_round_robin
//! ```

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

use futures_channel::mpsc;
use futures_util::future::{Either, select};
use futures_util::stream;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::codec::CompressionEncoding;
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::transport::{Certificate, ClientTlsConfig};
use grpc_compio::{Code, Request, Status};

use grpc_compio_interop::metrics::Metrics;
use grpc_compio_interop::pb::test_service_client::TestServiceClient;
use grpc_compio_interop::pb::unimplemented_service_client::UnimplementedServiceClient;
use grpc_compio_interop::pb::{
    BoolValue, EchoStatus, Empty, ResponseParameters, SimpleRequest, StreamingInputCallRequest,
    StreamingInputCallResponse, StreamingOutputCallRequest, StreamingOutputCallResponse,
    TestOrcaReport,
};
use grpc_compio_interop::{Flags, payload};
use grpc_compio_orca::OrcaLoadReport;
use grpc_compio_orca::client::{LoadReportLayer, OobWatcher};
use grpc_compio_otel::OtelObserver;
use opentelemetry::metrics::Meter;
use prost::Message;

/// The client every case calls through: a channel wrapped by grpc-compio-otel,
/// which records gRFC A66 metrics (into `--metrics_file` when set, else
/// nowhere).
type Client = TestServiceClient<Channel>;
type CaseResult = Result<(), String>;

const ECHO_INITIAL: &str = "x-grpc-test-echo-initial";
const ECHO_TRAILING: &str = "x-grpc-test-echo-trailing-bin";
const INITIAL_VALUE: &str = "test_initial_metadata_value";
const TRAILING_VALUE: &[u8] = &[0xab, 0xab, 0xab];

const REQUEST_SIZES: [i32; 4] = [27182, 8, 1828, 45904];
const RESPONSE_SIZES: [i32; 4] = [31415, 9, 2653, 58979];

macro_rules! ensure {
    ($cond:expr, $($fmt:tt)+) => {
        if !$cond {
            return Err(format!($($fmt)+));
        }
    };
}

fn err(status: Status) -> String {
    format!("{:?}: {}", status.code(), status.message())
}

fn body_len(p: &Option<grpc_compio_interop::pb::Payload>) -> usize {
    p.as_ref().map_or(0, |p| p.body.len())
}

fn simple(response_size: i32, request_size: i32) -> SimpleRequest {
    SimpleRequest {
        response_size,
        payload: Some(payload(request_size)),
        ..Default::default()
    }
}

fn output_request(response_size: i32, request_size: i32) -> StreamingOutputCallRequest {
    StreamingOutputCallRequest {
        response_parameters: vec![ResponseParameters {
            size: response_size,
            ..Default::default()
        }],
        payload: Some(payload(request_size)),
        ..Default::default()
    }
}

/// Runs `call`, or drops it once `after` passes: dropping a call is how
/// grpc-compio cancels it (the stream is reset).
async fn cancel_after<F: Future>(call: F, after: Duration) -> Option<F::Output> {
    let call = pin!(call);
    let timer = pin!(compio::time::sleep(after));
    match select(call, timer).await {
        Either::Left((out, _)) => Some(out),
        Either::Right(_) => None,
    }
}

async fn empty_unary(c: &Client) -> CaseResult {
    c.empty_call(Empty {}).await.map_err(err)?;
    Ok(())
}

async fn large_unary(c: &Client) -> CaseResult {
    let r = c.unary_call(simple(314159, 271828)).await.map_err(err)?;
    let len = body_len(&r.get_ref().payload);
    ensure!(
        len == 314159,
        "response payload is {len} bytes, want 314159"
    );
    Ok(())
}

async fn client_streaming(c: &Client) -> CaseResult {
    let requests = REQUEST_SIZES.map(|n| StreamingInputCallRequest {
        payload: Some(payload(n)),
        ..Default::default()
    });
    let r = c
        .streaming_input_call(stream::iter(requests))
        .await
        .map_err(err)?;
    let size = r.get_ref().aggregated_payload_size;
    ensure!(
        size == 74922,
        "aggregated_payload_size is {size}, want 74922"
    );
    Ok(())
}

async fn server_streaming(c: &Client) -> CaseResult {
    let request = StreamingOutputCallRequest {
        response_parameters: RESPONSE_SIZES
            .iter()
            .map(|&size| ResponseParameters {
                size,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let mut responses = c
        .streaming_output_call(request)
        .await
        .map_err(err)?
        .into_inner();
    let mut sizes = Vec::new();
    while let Some(r) = responses.message().await.map_err(err)? {
        sizes.push(body_len(&r.payload) as i32);
    }
    ensure!(
        sizes == RESPONSE_SIZES,
        "response sizes {sizes:?}, want {RESPONSE_SIZES:?}"
    );
    Ok(())
}

async fn ping_pong(c: &Client) -> CaseResult {
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(output_request(RESPONSE_SIZES[0], REQUEST_SIZES[0]))
        .unwrap();
    let mut responses = c.full_duplex_call(rx).await.map_err(err)?.into_inner();
    for i in 0..4 {
        if i > 0 {
            tx.unbounded_send(output_request(RESPONSE_SIZES[i], REQUEST_SIZES[i]))
                .unwrap();
        }
        let r = responses
            .message()
            .await
            .map_err(err)?
            .ok_or_else(|| format!("stream ended before response {i}"))?;
        let len = body_len(&r.payload) as i32;
        ensure!(
            len == RESPONSE_SIZES[i],
            "response {i} is {len} bytes, want {}",
            RESPONSE_SIZES[i]
        );
    }
    tx.close_channel();
    ensure!(
        responses.message().await.map_err(err)?.is_none(),
        "more responses than requests"
    );
    Ok(())
}

async fn empty_stream(c: &Client) -> CaseResult {
    let requests = stream::iter(Vec::<StreamingOutputCallRequest>::new());
    let mut responses = c
        .full_duplex_call(requests)
        .await
        .map_err(err)?
        .into_inner();
    ensure!(
        responses.message().await.map_err(err)?.is_none(),
        "got a response to an empty stream"
    );
    Ok(())
}

fn echo_metadata(metadata: &mut MetadataMap) {
    metadata.insert(ECHO_INITIAL, MetadataValue::from_static(INITIAL_VALUE));
    metadata.insert_bin(ECHO_TRAILING, MetadataValue::from_bytes(TRAILING_VALUE));
}

fn check_initial(metadata: &MetadataMap) -> CaseResult {
    let got = metadata.get(ECHO_INITIAL).and_then(|v| v.to_str().ok());
    ensure!(
        got == Some(INITIAL_VALUE),
        "initial metadata {ECHO_INITIAL} is {got:?}"
    );
    Ok(())
}

fn check_trailing(metadata: Option<&MetadataMap>) -> CaseResult {
    let got = metadata
        .and_then(|m| m.get_bin(ECHO_TRAILING))
        .and_then(|v| v.to_bytes().ok());
    ensure!(
        got.as_deref() == Some(TRAILING_VALUE),
        "trailing metadata {ECHO_TRAILING} is {got:?}"
    );
    Ok(())
}

async fn custom_metadata(c: &Client) -> CaseResult {
    // Full duplex first: its trailers are readable from the response stream.
    let mut request = Request::new(stream::iter([output_request(314159, 271828)]));
    echo_metadata(request.metadata_mut());
    let response = c.full_duplex_call(request).await.map_err(err)?;
    check_initial(response.metadata())?;
    let mut responses = response.into_inner();
    while responses.message().await.map_err(err)?.is_some() {}
    check_trailing(responses.trailers().await.map_err(err)?.as_ref())?;

    let mut request = Request::new(simple(314159, 271828));
    echo_metadata(request.metadata_mut());
    let response = c.unary_call(request).await.map_err(err)?;
    check_initial(response.metadata())?;
    check_trailing(response.trailers()).map_err(|e| format!("unary: {e}"))
}

/// max_concurrent_streams_connection_scaling: with the server limited to two
/// streams per connection and the channel to two connections, the first two
/// full-duplex calls share a connection and the third opens another.
async fn connection_scaling(c: &Client) -> CaseResult {
    let request = StreamingOutputCallRequest {
        response_parameters: vec![ResponseParameters {
            fill_peer_socket_address: Some(BoolValue { value: true }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut calls = Vec::new();
    let mut peers = Vec::new();
    for i in 1..=3 {
        let (tx, rx) = mpsc::unbounded();
        tx.unbounded_send(request.clone())
            .map_err(|e| e.to_string())?;
        let mut responses = c.full_duplex_call(rx).await.map_err(err)?.into_inner();
        let response = responses
            .message()
            .await
            .map_err(err)?
            .ok_or_else(|| format!("call {i}: no response"))?;
        ensure!(
            !response.peer_socket_address.is_empty(),
            "call {i}: no peer socket address"
        );
        peers.push(response.peer_socket_address);
        calls.push((tx, responses));
    }
    ensure!(
        peers[0] == peers[1],
        "the first two calls came from {} and {}, want one connection",
        peers[0],
        peers[1]
    );
    ensure!(
        peers[2] != peers[0],
        "the third call came from {}, as the first two did, want another connection",
        peers[2]
    );
    for (i, (tx, mut responses)) in calls.into_iter().enumerate() {
        drop(tx);
        let extra = responses.message().await.map_err(err)?;
        ensure!(extra.is_none(), "call {}: an extra response", i + 1);
    }
    Ok(())
}

/// `maxConnectionsPerSubchannel` from a `--service_config_json` with
/// `connectionScaling`, if it has one.
fn max_connections(service_config: &str) -> Option<usize> {
    let (_, rest) = service_config.split_once("\"maxConnectionsPerSubchannel\"")?;
    let digits: String = rest
        .trim_start_matches(|c: char| c == ':' || c.is_whitespace())
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

async fn status_case(c: &Client, message: &str) -> CaseResult {
    let status = EchoStatus {
        code: 2,
        message: message.to_string(),
    };
    let check = |s: Status, what: &str| -> CaseResult {
        ensure!(
            s.code() == Code::Unknown,
            "{what}: code {:?}, want Unknown",
            s.code()
        );
        ensure!(
            s.message() == message,
            "{what}: message {:?}, want {message:?}",
            s.message()
        );
        Ok(())
    };
    let request = SimpleRequest {
        response_status: Some(status.clone()),
        ..Default::default()
    };
    match c.unary_call(request).await {
        Ok(_) => return Err("unary: call succeeded".into()),
        Err(s) => check(s, "unary")?,
    }
    let request = StreamingOutputCallRequest {
        response_status: Some(status),
        ..Default::default()
    };
    let result = async {
        let mut responses = c
            .full_duplex_call(stream::iter([request]))
            .await?
            .into_inner();
        while responses.message().await?.is_some() {}
        Ok::<_, Status>(())
    };
    match result.await {
        Ok(()) => Err("full duplex: call succeeded".into()),
        Err(s) => check(s, "full duplex"),
    }
}

async fn unimplemented_method(c: &Client) -> CaseResult {
    match c.unimplemented_call(Empty {}).await {
        Ok(_) => Err("call succeeded".into()),
        Err(s) if s.code() == Code::Unimplemented => Ok(()),
        Err(s) => Err(format!("got {}, want Unimplemented", err(s))),
    }
}

async fn unimplemented_service(channel: Channel) -> CaseResult {
    let c = UnimplementedServiceClient::new(channel);
    match c.unimplemented_call(Empty {}).await {
        Ok(_) => Err("call succeeded".into()),
        Err(s) if s.code() == Code::Unimplemented => Ok(()),
        Err(s) => Err(format!("got {}, want Unimplemented", err(s))),
    }
}

async fn cancel_after_begin(c: &Client) -> CaseResult {
    // A client stream that never sends: the call can only end by cancelling.
    let requests = stream::pending::<StreamingInputCallRequest>();
    match cancel_after(c.streaming_input_call(requests), Duration::from_millis(200)).await {
        None => Ok(()),
        Some(Ok(_)) => Err("call succeeded before it was cancelled".into()),
        Some(Err(s)) => Err(format!("call ended before it was cancelled: {}", err(s))),
    }
}

async fn cancel_after_first_response(c: &Client) -> CaseResult {
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(output_request(31415, 27182)).unwrap();
    let mut responses = c.full_duplex_call(rx).await.map_err(err)?.into_inner();
    let first: Option<StreamingOutputCallResponse> = responses.message().await.map_err(err)?;
    ensure!(first.is_some(), "no first response");
    // Dropping the response stream resets the call.
    drop(responses);
    drop(tx);
    Ok(())
}

async fn timeout_on_sleeping_server(c: &Client) -> CaseResult {
    let mut request = Request::new(stream::iter([output_request(31415, 27182)]));
    request.set_timeout(Duration::from_millis(1));
    let result = async {
        let mut responses = c.full_duplex_call(request).await?.into_inner();
        while responses.message().await?.is_some() {}
        Ok::<_, Status>(())
    };
    match result.await {
        Err(s) if s.code() == Code::DeadlineExceeded => Ok(()),
        Err(s) => Err(format!("got {}, want DeadlineExceeded", err(s))),
        // The spec allows a server fast enough to answer within 1ms.
        Ok(()) => Ok(()),
    }
}

async fn soak(
    endpoint: &Endpoint,
    c: &Client,
    wrap: &Wrap,
    flags: &Flags,
    new_channel: bool,
) -> CaseResult {
    let iterations: u32 = flags.num("soak_iterations", 10)?;
    let max_failures: u32 = flags.num("soak_max_failures", 0)?;
    let max_latency =
        Duration::from_millis(flags.num("soak_per_iteration_max_acceptable_latency_ms", 1000)?);
    let overall = Duration::from_secs(flags.num("soak_overall_timeout_seconds", 60)?);
    let start = Instant::now();
    let mut failures = 0;
    for i in 0..iterations {
        ensure!(
            start.elapsed() < overall,
            "soak ran past {overall:?} at iteration {i}"
        );
        let began = Instant::now();
        let result = if new_channel {
            let channel = endpoint.connect().await.map_err(|e| e.to_string())?;
            large_unary(&wrap.client(channel)).await
        } else {
            large_unary(c).await
        };
        let latency = began.elapsed();
        if let Err(e) = result.and_then(|()| {
            ensure!(
                latency <= max_latency,
                "latency {latency:?} over {max_latency:?}"
            );
            Ok(())
        }) {
            eprintln!("soak iteration {i} failed: {e}");
            failures += 1;
        }
    }
    ensure!(
        failures <= max_failures,
        "{failures} of {iterations} iterations failed"
    );
    Ok(())
}

/// The report the ORCA cases send: `orca_per_rpc` all of it, `orca_oob`
/// all but the request cost.
fn orca_report(cpu: f64, memory: f64, cost: Option<f64>, util: f64) -> TestOrcaReport {
    TestOrcaReport {
        cpu_utilization: cpu,
        memory_utilization: memory,
        request_cost: cost.map(|c| ("cost".to_string(), c)).into_iter().collect(),
        utilization: [("util".to_string(), util)].into(),
    }
}

/// Whether `got` carries exactly the metrics of `want`.
fn orca_matches(got: &OrcaLoadReport, want: &TestOrcaReport) -> bool {
    let expected = OrcaLoadReport {
        cpu_utilization: want.cpu_utilization,
        mem_utilization: want.memory_utilization,
        request_cost: want.request_cost.clone(),
        utilization: want.utilization.clone(),
        ..Default::default()
    };
    *got == expected
}

/// The per-call report reaches the client. The interop descriptions read it
/// in a custom load balancer; this client has none (the pluggable policy
/// API comes later), so it reads it through the same per-call hook a policy
/// would use.
async fn orca_per_rpc(channel: Channel) -> CaseResult {
    let seen: Rc<RefCell<Vec<OrcaLoadReport>>> = Rc::default();
    let sink = seen.clone();
    let channel = channel.layer(LoadReportLayer::new(move |report| {
        sink.borrow_mut().push(report.clone());
    }));
    let want = orca_report(0.8210, 0.5847, Some(3456.32), 0.30499);
    let request = SimpleRequest {
        orca_per_query_report: Some(want.clone()),
        ..Default::default()
    };
    TestServiceClient::new(channel)
        .unary_call(request)
        .await
        .map_err(err)?;
    let seen = seen.borrow();
    ensure!(seen.len() == 1, "got {} load reports, want 1", seen.len());
    ensure!(
        orca_matches(&seen[0], &want),
        "load report {:?}, want {want:?}",
        seen[0]
    );
    Ok(())
}

/// Waits up to ten seconds for an out-of-band report matching `want`.
async fn wait_for_oob(last: &RefCell<Option<OrcaLoadReport>>, want: &TestOrcaReport) -> CaseResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if last
            .borrow()
            .as_ref()
            .is_some_and(|r| orca_matches(r, want))
        {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "no out-of-band report matching {want:?} in 10s; last {:?}",
            last.borrow()
        );
        compio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Out-of-band reports reach the client, through a listener at a
/// one-second interval.
async fn orca_oob(c: &Client, channel: Channel) -> CaseResult {
    let watcher = OobWatcher::new(channel);
    let last: Rc<RefCell<Option<OrcaLoadReport>>> = Rc::default();
    let sink = last.clone();
    let _listener = watcher.register(Duration::from_secs(1), move |report| {
        *sink.borrow_mut() = Some(report.clone());
    });

    let request = |report: TestOrcaReport| StreamingOutputCallRequest {
        response_parameters: vec![ResponseParameters {
            size: 1,
            ..Default::default()
        }],
        orca_oob_report: Some(report),
        ..Default::default()
    };
    let reports = [
        orca_report(0.8210, 0.5847, None, 0.30499),
        orca_report(0.29309, 0.2, None, 0.2039),
    ];
    // The first request goes with the call: a server may wait for it
    // before it answers.
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(request(reports[0].clone())).unwrap();
    let mut responses = c.full_duplex_call(rx).await.map_err(err)?.into_inner();
    for (i, want) in reports.iter().enumerate() {
        if i > 0 {
            tx.unbounded_send(request(want.clone())).unwrap();
        }
        responses
            .message()
            .await
            .map_err(err)?
            .ok_or("stream ended before the response")?;
        wait_for_oob(&last, want).await?;
    }
    tx.close_channel();
    ensure!(
        responses.message().await.map_err(err)?.is_none(),
        "more responses than requests"
    );
    Ok(())
}

/// Makes the clients of a run, all recording into one meter under one
/// target.
struct Wrap {
    meter: Meter,
    target: String,
}

impl Wrap {
    fn client(&self, channel: Channel) -> Client {
        TestServiceClient::new(
            channel.observer(OtelObserver::client(&self.meter, self.target.clone())),
        )
    }
}

// Load balancing across several servers. Not in gRPC's interop test
// descriptions, which run against one server: these take every server's
// address in --server_addresses (host:port, comma-separated, any of them
// may be down) and check which server answered each call by the address
// the call's connection went to.

/// The addresses of --server_addresses.
fn lb_addresses(flags: &Flags) -> Result<Vec<SocketAddr>, String> {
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
async fn lb_spread(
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
async fn lb_case(flags: &Flags, case: &str) -> CaseResult {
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
fn lb_policy_client(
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
fn lb_live(addrs: &[SocketAddr]) -> Vec<SocketAddr> {
    addrs
        .iter()
        .copied()
        .filter(|a| std::net::TcpStream::connect_timeout(a, Duration::from_secs(1)).is_ok())
        .collect()
}

/// Which server answered `request`, made fresh for each of `n` calls; a
/// failed call counts under `None`.
async fn lb_count(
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
async fn lb_warm_up(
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

fn lb_request() -> Request<SimpleRequest> {
    let mut request = Request::new(simple(1, 1));
    request.set_wait_for_ready(true);
    request
}

async fn lb_policy_case(flags: &Flags, case: &str) -> CaseResult {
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

async fn run(flags: &Flags, metrics: Option<&Metrics>) -> CaseResult {
    let case = flags.str("test_case", "large_unary");
    if matches!(
        case,
        "lb_pick_first" | "lb_round_robin" | "lb_service_config"
    ) {
        return lb_case(flags, case).await;
    }
    if case == "lb_grpclb" {
        return lb_grpclb_case(flags).await;
    }
    if matches!(
        case,
        "lb_least_request" | "lb_ring_hash" | "lb_weighted_round_robin" | "lb_outlier_detection"
    ) {
        return lb_policy_case(flags, case).await;
    }
    let tls = flags.bool("use_tls", false);
    let host = flags.str("server_host", "localhost");
    let port: u16 = flags.num("server_port", 10000)?;
    let host = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    let scheme = if tls { "https" } else { "http" };
    let mut endpoint =
        Endpoint::from_shared(format!("{scheme}://{host}:{port}")).map_err(|e| e.to_string())?;
    if tls {
        // gRPC's interop clients trust the interop test CA with
        // --use_test_ca; ours reads it from --test_certs_dir.
        if !flags.bool("use_test_ca", false) {
            return Err("--use_tls needs --use_test_ca (no system roots here)".into());
        }
        let ca = grpc_compio_interop::test_cert(flags, "ca.pem")?;
        let mut config = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca));
        let name = flags.str("server_host_override", "");
        if !name.is_empty() {
            config = config.domain_name(name);
        }
        endpoint = endpoint.tls_config(config).map_err(|e| e.to_string())?;
    }
    // ALTS through the handshaker service at --alts_handshaker_service_address
    // (Google Cloud's without it), as grpc-go's interop client takes it.
    if flags.bool("use_alts", false) {
        let mut alts = grpc_compio_alts::AltsClient::new();
        let handshaker = flags.str("alts_handshaker_service_address", "");
        if !handshaker.is_empty() {
            alts = alts
                .handshaker_service_address(handshaker)
                .map_err(|e| e.to_string())?;
        }
        endpoint = endpoint
            .handshaker_with(move || alts.clone())
            .map_err(|e| e.to_string())?;
    }
    if flags.bool("use_http3", false) {
        endpoint = endpoint.http3(true);
    }
    let endpoint = match max_connections(flags.str("service_config_json", "")) {
        Some(max) => endpoint.max_connections_per_address(max),
        None => endpoint,
    };
    // Method configs (timeouts, retry and hedging policies) apply as the
    // official clients apply them. Configs used only for their other parts
    // (the connection scaling and ORCA ones) may not parse here.
    let service_config = flags.str("service_config_json", "");
    let endpoint = match service_config.parse::<ServiceConfig>() {
        Ok(config) if service_config.contains("methodConfig") => endpoint.service_config(config),
        Err(e) if service_config.contains("methodConfig") => {
            return Err(format!("bad --service_config_json: {e}"));
        }
        _ => endpoint,
    };
    let channel = endpoint.connect().await.map_err(|e| e.to_string())?;
    // The target as gRPC C++ labels it, so the metrics compare.
    let wrap = Wrap {
        meter: metrics.map_or_else(
            || opentelemetry::global::meter("grpc-compio-interop"),
            Metrics::meter,
        ),
        target: format!("dns:///{host}:{port}"),
    };
    let c = wrap.client(channel.clone());
    match case {
        "empty_unary" => empty_unary(&c).await,
        "large_unary" => large_unary(&c).await,
        "client_streaming" => client_streaming(&c).await,
        "server_streaming" => server_streaming(&c).await,
        "ping_pong" => ping_pong(&c).await,
        "empty_stream" => empty_stream(&c).await,
        "custom_metadata" => custom_metadata(&c).await,
        "status_code_and_message" => status_case(&c, "test status message").await,
        "special_status_message" => {
            status_case(
                &c,
                "\t\ntest with whitespace\r\nand Unicode BMP \u{263A} and non-BMP \u{1F608}\t\n",
            )
            .await
        }
        "unimplemented_method" => unimplemented_method(&c).await,
        "unimplemented_service" => unimplemented_service(channel).await,
        "cancel_after_begin" => cancel_after_begin(&c).await,
        "cancel_after_first_response" => cancel_after_first_response(&c).await,
        "timeout_on_sleeping_server" => timeout_on_sleeping_server(&c).await,
        "rpc_soak" => soak(&endpoint, &c, &wrap, flags, false).await,
        "channel_soak" => soak(&endpoint, &c, &wrap, flags, true).await,
        "max_concurrent_streams_connection_scaling" => connection_scaling(&c).await,
        "client_compressed_unary" => client_compressed_unary(&c, &channel).await,
        "server_compressed_unary" => server_compressed_unary(&c).await,
        "client_compressed_streaming" => client_compressed_streaming(&channel).await,
        "server_compressed_streaming" => server_compressed_streaming(&c).await,
        "per_call_creds" => {
            grpc_compio_interop::creds_case::run(endpoint.clone(), &format!("{host}:{port}")).await
        }
        "orca_per_rpc" => orca_per_rpc(channel).await,
        "orca_oob" => orca_oob(&c, channel).await,
        other => Err(format!("not implemented: {other}")),
    }
}

#[compio::main]
async fn main() {
    let flags = match Flags::from_env() {
        Ok(flags) => flags,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let case = flags.str("test_case", "large_unary").to_string();
    let metrics_file = flags.str("metrics_file", "").to_string();
    let metrics = (!metrics_file.is_empty()).then(Metrics::new);
    let result = run(&flags, metrics.as_ref()).await;
    if let Some(metrics) = &metrics
        && let Err(e) = metrics.write(std::path::Path::new(&metrics_file))
    {
        eprintln!("cannot write {metrics_file}: {e}");
        std::process::exit(1);
    }
    match result {
        Ok(()) => println!("{case}: passed"),
        Err(e) => {
            eprintln!("{case}: FAILED: {e}");
            std::process::exit(1);
        }
    }
}

fn yes(value: bool) -> Option<BoolValue> {
    Some(BoolValue { value })
}

fn gzip(data: &[u8]) -> bytes::Bytes {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).expect("writing to a Vec");
    encoder.finish().expect("writing to a Vec").into()
}

/// Calls the server could refuse as a probe must fail INVALID_ARGUMENT.
fn probe_refused<T>(result: Result<T, Status>, what: &str) -> CaseResult {
    match result {
        Err(status) if status.code() == Code::InvalidArgument => Ok(()),
        Err(status) => Err(format!("{what}: {status}, want INVALID_ARGUMENT")),
        Ok(_) => Err(format!("{what} succeeded, want INVALID_ARGUMENT")),
    }
}

async fn client_compressed_unary(c: &Client, channel: &Channel) -> CaseResult {
    let request = |expect| SimpleRequest {
        expect_compressed: yes(expect),
        ..simple(314159, 271828)
    };
    // The probe: an uncompressed message the request says is compressed.
    let probe = request(true).encode_to_vec().into();
    probe_refused(
        raw_call(
            channel,
            "/grpc.testing.TestService/UnaryCall",
            [(probe, false)],
        )
        .await,
        "the probe",
    )?;
    let compressing = c.clone().send_compressed(CompressionEncoding::Gzip);
    let r = compressing.unary_call(request(true)).await.map_err(err)?;
    let len = body_len(&r.get_ref().payload);
    ensure!(
        len == 314159,
        "compressed request: payload {len} bytes, want 314159"
    );
    let r = c.unary_call(request(false)).await.map_err(err)?;
    let len = body_len(&r.get_ref().payload);
    ensure!(
        len == 314159,
        "plain request: payload {len} bytes, want 314159"
    );
    Ok(())
}

async fn server_compressed_unary(c: &Client) -> CaseResult {
    let accepting = c.clone().accept_compressed(CompressionEncoding::Gzip);
    for compressed in [true, false] {
        let request = SimpleRequest {
            response_compressed: yes(compressed),
            ..simple(314159, 271828)
        };
        let r = accepting.unary_call(request).await.map_err(err)?;
        let len = body_len(&r.get_ref().payload);
        ensure!(
            len == 314159,
            "response_compressed={compressed}: payload {len} bytes, want 314159"
        );
    }
    Ok(())
}

async fn client_compressed_streaming(channel: &Channel) -> CaseResult {
    const PATH: &str = "/grpc.testing.TestService/StreamingInputCall";
    // The probe: one uncompressed message the request says is compressed.
    let probe = StreamingInputCallRequest {
        payload: Some(payload(27182)),
        expect_compressed: yes(true),
    };
    probe_refused(
        raw_call(channel, PATH, [(probe.encode_to_vec().into(), false)]).await,
        "the probe",
    )?;
    // The first message compressed and the second not, on one stream.
    let first = StreamingInputCallRequest {
        payload: Some(payload(27182)),
        expect_compressed: yes(true),
    };
    let second = StreamingInputCallRequest {
        payload: Some(payload(45904)),
        expect_compressed: yes(false),
    };
    let messages = [
        (gzip(&first.encode_to_vec()), true),
        (second.encode_to_vec().into(), false),
    ];
    let message = raw_call(channel, PATH, messages)
        .await
        .map_err(err)?
        .ok_or("no response message")?;
    let response = StreamingInputCallResponse::decode(message).map_err(|e| e.to_string())?;
    ensure!(
        response.aggregated_payload_size == 73086,
        "aggregated_payload_size is {}, want 73086",
        response.aggregated_payload_size
    );
    Ok(())
}

async fn server_compressed_streaming(c: &Client) -> CaseResult {
    let accepting = c.clone().accept_compressed(CompressionEncoding::Gzip);
    let request = StreamingOutputCallRequest {
        response_parameters: [(true, 31415), (false, 92653)]
            .into_iter()
            .map(|(compressed, size)| ResponseParameters {
                size,
                compressed: yes(compressed),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let mut responses = accepting
        .streaming_output_call(request)
        .await
        .map_err(err)?
        .into_inner();
    let mut sizes = Vec::new();
    while let Some(r) = responses.message().await.map_err(err)? {
        sizes.push(body_len(&r.payload));
    }
    ensure!(
        sizes == [31415, 92653],
        "response sizes {sizes:?}, want [31415, 92653]"
    );
    Ok(())
}

/// A call sending `messages` as given (each already gzipped when flagged
/// compressed), and its one response message. It names gzip in
/// `grpc-encoding` only when a message is compressed, and always accepts
/// gzip responses, as gRPC C++'s interop client does.
async fn raw_call(
    channel: &Channel,
    path: &str,
    messages: impl IntoIterator<Item = (bytes::Bytes, bool)>,
) -> Result<Option<bytes::Bytes>, Status> {
    let messages: Vec<_> = messages.into_iter().collect();
    let mut request = Request::new(());
    let metadata = request.metadata_mut();
    if messages.iter().any(|(_, compressed)| *compressed) {
        metadata.insert("grpc-encoding", MetadataValue::from_static("gzip"));
    }
    metadata.insert(
        "grpc-accept-encoding",
        MetadataValue::from_static("identity, gzip"),
    );
    let call = channel.call(path, request, 4 << 20).await?;
    for (message, compressed) in messages {
        if compressed {
            call.send_compressed_message(message).await?;
        } else {
            call.send_message(message).await?;
        }
    }
    call.close_send();
    call.message().await
}

// lb_grpclb (gRFC A26): the grpclb policy against a grpclb balancer
// (grpc-go's interop/fake_grpclb) at --balancer_address, which lists the
// servers of --server_addresses. Calls go to every server, through the
// balancer's list; the balancer is asked about --grpclb_service_name.

/// Hands the channel one update naming the balancer, then nothing more.
struct BalancerOnly(Option<grpc_compio::client::resolver::ResolverUpdate>);

impl grpc_compio::client::resolver::NameResolver for BalancerOnly {
    async fn next(&mut self) -> Result<grpc_compio::client::resolver::ResolverUpdate, Status> {
        match self.0.take() {
            Some(update) => Ok(update),
            None => std::future::pending().await,
        }
    }
}

async fn lb_grpclb_case(flags: &Flags) -> CaseResult {
    use grpc_compio::client::lb::{GrpclbBalancer, GrpclbBalancers, Registry};
    use grpc_compio::client::resolver::ResolverUpdate;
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
    let channel = Channel::balanced(
        Endpoint::from_static("http://lb-interop"),
        BalancerOnly(Some(update)),
    )
    .policy(policy)
    .registry(registry)
    .build();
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
