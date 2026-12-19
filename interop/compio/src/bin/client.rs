//! grpc-compio's interop client: runs one case of gRPC's interop test
//! descriptions against a server and exits non-zero if it fails.
//!
//! ```text
//! interop-client --server_host=localhost --server_port=10000 --test_case=large_unary
//! ```

use std::future::Future;
use std::pin::pin;
use std::time::{Duration, Instant};

use futures_channel::mpsc;
use futures_util::future::{Either, select};
use futures_util::stream;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::transport::{Certificate, ClientTlsConfig};
use grpc_compio::{Code, Request, Status};

use grpc_compio_interop::pb::test_service_client::TestServiceClient;
use grpc_compio_interop::pb::unimplemented_service_client::UnimplementedServiceClient;
use grpc_compio_interop::pb::{
    BoolValue, EchoStatus, Empty, ResponseParameters, SimpleRequest, StreamingInputCallRequest,
    StreamingOutputCallRequest, StreamingOutputCallResponse,
};
use grpc_compio_interop::{Flags, payload};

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

async fn soak(endpoint: &Endpoint, c: &Client, flags: &Flags, new_channel: bool) -> CaseResult {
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
            large_unary(&TestServiceClient::new(channel)).await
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

async fn run(flags: &Flags) -> CaseResult {
    let tls = flags.bool("use_tls", false);
    let host = flags.str("server_host", "localhost");
    let port: u16 = flags.num("server_port", 10000)?;
    let case = flags.str("test_case", "large_unary");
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
    if flags.bool("use_http3", false) {
        endpoint = endpoint.http3(true);
    }
    let endpoint = match max_connections(flags.str("service_config_json", "")) {
        Some(max) => endpoint.max_connections(max),
        None => endpoint,
    };
    let channel = endpoint.connect().await.map_err(|e| e.to_string())?;
    let c = TestServiceClient::new(channel.clone());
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
        "rpc_soak" => soak(&endpoint, &c, flags, false).await,
        "channel_soak" => soak(&endpoint, &c, flags, true).await,
        "max_concurrent_streams_connection_scaling" => connection_scaling(&c).await,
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
    match run(&flags).await {
        Ok(()) => println!("{case}: passed"),
        Err(e) => {
            eprintln!("{case}: FAILED: {e}");
            std::process::exit(1);
        }
    }
}
