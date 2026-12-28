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
use std::sync::Arc;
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
use grpc_compio_orca::client::{LoadReportInterceptor, OobWatcher};
use grpc_compio_otel::OtelObserver;
use opentelemetry::metrics::MeterProvider;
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

mod cases;
mod compression;
mod lb;
mod orca;

use cases::*;
use compression::*;
use lb::*;
use orca::*;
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
        provider: match metrics {
            Some(metrics) => Arc::new(metrics.provider().clone()),
            None => opentelemetry::global::meter_provider(),
        },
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
