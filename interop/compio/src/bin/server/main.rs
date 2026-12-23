//! grpc-compio's interop server: `grpc.testing.TestService` as gRPC's
//! interop test descriptions define it, with the health service and
//! reflection (v1 and v1alpha) for the health and reflection interop.
//!
//! ```text
//! interop-server --port=10000 [--max_concurrent_streams=N] [--health_status=NOT_SERVING]
//!   [--use_tls --test_certs_dir=DIR [--port_http3=PORT]]
//!   [--use_alts [--alts_handshaker_service_address=HOST:PORT]]
//! interop-server --port=10000 --slots=N   # every call routed by its message
//! ```
//!
//! Besides the interop test descriptions, it follows the `rpc-behavior`
//! header of gRPC's xDS test server on `EmptyCall` and `UnaryCall`, for the
//! retry and hedging scenarios (see `grpc_compio_interop::behavior`).
//! `--default_rpc_behavior=<value>` applies to calls without the header, so
//! clients that can't send it (the official ones) can be tested too.
//! `--orca_per_query_qps=Q` adds qps `Q` to every per-query ORCA report, for
//! the weighted_round_robin load-balancing interop case.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::OnceLock;
use std::task::{Poll, Waker};
use std::time::Duration;

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::{CompressionEncoding, Streaming};
use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::server::{Router, Server};
use grpc_compio::service::CallType;
use grpc_compio::transport::{Identity, ServerTlsConfig};
use grpc_compio::{Code, Request, Response, Status, rt};
use grpc_compio_orca::{BackendMetrics, CallMetricRecorder, OrcaService, ServerMetricRecorder};

use grpc_compio_health::{HealthReporter, ServingStatus};
use grpc_compio_interop::behavior::{self, Step};
use grpc_compio_interop::metrics::Metrics;
use grpc_compio_interop::pb::test_service_server::{TestService, TestServiceServer};
use grpc_compio_interop::pb::{
    BoolValue, EchoStatus, Empty, ResponseParameters, SimpleRequest, SimpleResponse,
    StreamingInputCallRequest, StreamingInputCallResponse, StreamingOutputCallRequest,
    StreamingOutputCallResponse, TestOrcaReport,
};
use grpc_compio_interop::{Flags, payload, pb, test_cert};
use grpc_compio_otel::OtelObserver;
use grpc_compio_reflection::server::Builder;

mod compression;
mod service;
mod slots;

use compression::*;

const ECHO_INITIAL: &str = "x-grpc-test-echo-initial";
const ECHO_TRAILING: &str = "x-grpc-test-echo-trailing-bin";

type ResponseStream = LocalBoxStream<'static, Result<StreamingOutputCallResponse, Status>>;

/// The test service; `hostname` is matched by `rpc-behavior`'s `hostname=`.
/// Its out-of-band ORCA metrics are what the last `orca_oob_report` of
/// the `FullDuplexCall` that holds `oob` set.
struct Interop {
    hostname: String,
    /// The `rpc-behavior` of calls that carry none (`--default_rpc_behavior`),
    /// so clients that can't set the header still meet it.
    default_behavior: Option<String>,
    server_metrics: ServerMetricRecorder,
    oob: Rc<OobLock>,
}

/// Carries out the call's `rpc-behavior` header, if any: sleeps, hangs,
/// or fails with the code asked for.
async fn behave(
    metadata: &MetadataMap,
    hostname: &str,
    default: Option<&str>,
) -> Result<(), Status> {
    let mut values: Vec<&str> = metadata
        .get_all(behavior::RPC_BEHAVIOR)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    if values.is_empty() {
        values.extend(default);
    }
    if values.is_empty() {
        return Ok(());
    }
    let previous = metadata
        .get(behavior::PREVIOUS_ATTEMPTS)
        .and_then(|v| v.to_str().ok()?.parse().ok())
        .unwrap_or(0);
    for step in behavior::plan(values, previous, hostname) {
        match step {
            Step::Sleep(d) => rt::sleep(d).await,
            Step::KeepOpen => std::future::pending::<()>().await,
            Step::Fail(code) => {
                return Err(Status::new(
                    Code::from(code),
                    format!("failed as rpc-behavior asked (attempt {previous})"),
                ));
            }
        }
    }
    Ok(())
}

/// Lets one `FullDuplexCall` at a time set the out-of-band metrics, from
/// its first `orca_oob_report` until it ends, as the interop descriptions
/// ask.
#[derive(Default)]
struct OobLock {
    held: Cell<bool>,
    waiting: RefCell<Vec<Waker>>,
}

impl OobLock {
    async fn acquire(self: &Rc<Self>) -> OobGuard {
        poll_fn(|cx| {
            if self.held.replace(true) {
                self.waiting.borrow_mut().push(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        OobGuard(Rc::clone(self))
    }
}

struct OobGuard(Rc<OobLock>);

impl Drop for OobGuard {
    fn drop(&mut self) {
        self.0.held.set(false);
        let waiting = std::mem::take(&mut *self.0.waiting.borrow_mut());
        waiting.into_iter().for_each(Waker::wake);
    }
}

/// The qps every per-query report carries (`--orca_per_query_qps`): the
/// interop `TestOrcaReport` has no qps, which weighted_round_robin weights
/// need (gRFC A58).
static PER_QUERY_QPS: OnceLock<f64> = OnceLock::new();

/// Records a unary call's `orca_per_query_report` as its backend metrics,
/// with the `--orca_per_query_qps` qps if set.
fn record_per_query(report: &TestOrcaReport, metrics: &CallMetricRecorder) {
    metrics
        .record_cpu_utilization(report.cpu_utilization)
        .record_memory_utilization(report.memory_utilization);
    if let Some(qps) = PER_QUERY_QPS.get() {
        metrics.record_qps(*qps);
    }
    for (name, value) in &report.request_cost {
        metrics.record_request_cost(name.clone(), *value);
    }
    for (name, value) in &report.utilization {
        metrics.record_utilization(name.clone(), *value);
    }
}

/// Makes `report` the server's out-of-band metrics, replacing all others.
fn set_oob(report: &TestOrcaReport, metrics: &ServerMetricRecorder) {
    metrics.clear_application_utilization();
    metrics.clear_qps();
    metrics.clear_eps();
    metrics.clear_cpu_utilization();
    metrics.clear_memory_utilization();
    metrics.set_cpu_utilization(report.cpu_utilization);
    metrics.set_memory_utilization(report.memory_utilization);
    metrics.set_all_named_utilization(report.utilization.clone());
}

/// Echoes the headers the client asked for: echo-initial in `response`'s
/// metadata, echo-trailing in its trailers.
fn echo_metadata<T>(request: &MetadataMap, response: &mut Response<T>) {
    if let Some(v) = request.get(ECHO_INITIAL) {
        response.metadata_mut().insert(ECHO_INITIAL, v.clone());
    }
    if let Some(v) = request.get_bin(ECHO_TRAILING) {
        response.trailers_mut().insert_bin(ECHO_TRAILING, v.clone());
    }
}

/// The token of the call's `authorization: Bearer <token>` header.
fn bearer_token(metadata: &MetadataMap) -> Option<String> {
    let value = metadata.get("authorization")?.to_str().ok()?;
    Some(value.strip_prefix("Bearer ")?.to_owned())
}

/// The status a request asks the server to end with, if any. It carries the
/// echo-trailing header, as a failed call sends only its status's metadata.
fn requested_status(status: Option<&EchoStatus>, request: &MetadataMap) -> Option<Status> {
    let status = status.filter(|s| s.code != 0)?;
    let mut metadata = MetadataMap::new();
    if let Some(v) = request.get_bin(ECHO_TRAILING) {
        metadata.insert_bin(ECHO_TRAILING, v.clone());
    }
    Some(Status::with_metadata(
        Code::from(status.code),
        status.message.clone(),
        metadata,
    ))
}

/// This server has no compression: a message the client says it sent
/// compressed arrived uncompressed, or the call was refused earlier for its
/// `grpc-encoding`.
fn check_not_expecting_compression(expect: Option<&BoolValue>) -> Result<(), Status> {
    if expect.is_some_and(|e| e.value) {
        return Err(Status::invalid_argument(
            "expected a compressed message, got an uncompressed one",
        ));
    }
    Ok(())
}

fn output(params: &ResponseParameters, peer: Option<SocketAddr>) -> StreamingOutputCallResponse {
    StreamingOutputCallResponse {
        payload: Some(payload(params.size)),
        peer_socket_address: match (&params.fill_peer_socket_address, peer) {
            (Some(BoolValue { value: true }), Some(peer)) => peer.to_string(),
            _ => String::new(),
        },
    }
}

async fn pause(params: &ResponseParameters) {
    if params.interval_us > 0 {
        compio::time::sleep(Duration::from_micros(params.interval_us as u64)).await;
    }
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let flags = Flags::from_env()?;
    let port: u16 = flags.num("port", 10000)?;
    // HTTP/3 on this UDP port as well (grpc-dotnet's flag); needs --use_tls.
    let port_http3: u16 = flags.num("port_http3", 0)?;
    // max_concurrent_streams_connection_scaling needs a server that allows
    // two streams per connection (validate.sh passes 2).
    let max_streams: u32 = flags.num("max_concurrent_streams", 0)?;
    // For the health interop (scripts/interop/introspect.sh): the status of
    // the whole server and of grpc.testing.TestService.
    let health_status = match flags.str("health_status", "SERVING") {
        "SERVING" => ServingStatus::Serving,
        "NOT_SERVING" => ServingStatus::NotServing,
        other => return Err(format!("bad --health_status={other}").into()),
    };
    let health = HealthReporter::new();
    health.set_service_status("", health_status);
    health.set_service_status("grpc.testing.TestService", health_status);
    let reflection = Builder::configure()
        .register_encoded_file_descriptor_set(pb::FILE_DESCRIPTOR_SET)
        .register_encoded_file_descriptor_set(grpc_compio_health::pb::FILE_DESCRIPTOR_SET)
        .build()?;
    // gRPC's interop servers present the interop test certificate
    // (server1) with --use_tls.
    let tls = if flags.bool("use_tls", false) {
        let identity = Identity::from_pem(
            test_cert(&flags, "server1.pem")?,
            test_cert(&flags, "server1.key")?,
        );
        Some(ServerTlsConfig::new().identity(identity))
    } else {
        None
    };
    if port_http3 != 0 && tls.is_none() {
        return Err("--port_http3 needs --use_tls".into());
    }
    // ALTS through the handshaker service at --alts_handshaker_service_address
    // (Google Cloud's without it).
    let alts = if flags.bool("use_alts", false) {
        let mut alts = grpc_compio_alts::AltsServer::new();
        let handshaker = flags.str("alts_handshaker_service_address", "");
        if !handshaker.is_empty() {
            alts = alts.handshaker_service_address(handshaker)?;
        }
        Some(alts)
    } else {
        None
    };
    // What rpc-behavior's `hostname=` prefix matches.
    let hostname = match flags.str("hostname", "") {
        "" => std::fs::read_to_string("/proc/sys/kernel/hostname")
            .map(|h| h.trim().to_owned())
            .unwrap_or_default(),
        name => name.to_owned(),
    };
    let default_behavior =
        Some(flags.str("default_rpc_behavior", "").to_owned()).filter(|b| !b.is_empty());
    // `--slots=N`: plaintext h2 on N slots, routed by the request message.
    let slots: usize = flags.num("slots", 0)?;
    if slots > 0 {
        return slots::serve(slots, port, hostname, default_behavior).await;
    }
    let qps: f64 = flags.num("orca_per_query_qps", 0.0)?;
    if qps > 0.0 {
        let _ = PER_QUERY_QPS.set(qps);
    }
    // Out-of-band ORCA metrics, shared by the h2 and HTTP/3 routers.
    let server_metrics = ServerMetricRecorder::new();
    let oob: Rc<OobLock> = Rc::default();
    // With --metrics_file, grpc-compio-otel records gRFC A66 metrics, and
    // the file is rewritten every 100 ms while the server runs.
    let metrics_file = flags.str("metrics_file", "").to_string();
    let metrics = (!metrics_file.is_empty()).then(|| Rc::new(Metrics::new()));
    if let Some(metrics) = metrics.clone() {
        rt::spawn(async move {
            loop {
                rt::sleep(Duration::from_millis(100)).await;
                if let Err(e) = metrics.write(std::path::Path::new(&metrics_file)) {
                    eprintln!("cannot write {metrics_file}: {e}");
                }
            }
        })
        .detach();
    }
    let router =
        |addr: SocketAddr, http3_only: bool| -> Result<Router, Box<dyn std::error::Error>> {
            let mut server = Server::builder()
                .listen(addr)
                .http3_only(http3_only)
                .max_concurrent_streams((max_streams > 0).then_some(max_streams));
            if let Some(metrics) = &metrics {
                server = server.observer(OtelObserver::new(metrics.provider()));
            }
            if let Some(tls) = &tls {
                server = server.tls_config(tls.clone())?;
            }
            if let Some(alts) = &alts {
                let alts = alts.clone();
                server = server.handshaker_with(move || alts.clone())?;
            }
            Ok(server
                // Per-query reports for orca_per_rpc; out-of-band ones, at least
                // a second apart, for orca_oob.
                .add_service(BackendMetrics::new(WithCompression(
                    TestServiceServer::new(Interop {
                        hostname: hostname.clone(),
                        default_behavior: default_behavior.clone(),
                        server_metrics: server_metrics.clone(),
                        oob: Rc::clone(&oob),
                    }),
                    RpcBehavior {
                        hostname: hostname.clone(),
                        default: default_behavior.clone(),
                    },
                )))
                .add_service(
                    OrcaService::new(&server_metrics)
                        .min_report_interval(Duration::from_secs(1))
                        .into_server(),
                )
                .add_service(health.service().into_server())
                .add_service(reflection.v1())
                .add_service(reflection.v1alpha()))
        };
    let addr: SocketAddr = format!("[::]:{port}").parse()?;
    eprintln!("grpc-compio interop server listening on {addr}");
    let h2 = router(addr, false)?.serve();
    if port_http3 == 0 {
        h2.await?;
        return Ok(());
    }
    {
        let udp: SocketAddr = format!("[::]:{port_http3}").parse()?;
        eprintln!("grpc-compio interop server listening on {udp} (HTTP/3)");
        let h3 = router(udp, true)?.serve();
        let (h2, h3) = futures_util::future::join(h2, h3).await;
        h2?;
        h3?;
        Ok(())
    }
}
