//! grpc-compio's side of the trace propagation interop (gRFC A72;
//! scripts/interop/tracing.sh), with the same flags as grpc-go's peer
//! (interop/go/tracepeer):
//!
//! ```text
//! interop-tracepeer server --port=P [--next=HOST:PORT] --propagator=w3c|bin --spans=FILE
//! interop-tracepeer client --server=HOST:PORT --propagator=w3c|bin --spans=FILE
//! interop-tracepeer check --spans=FILE[,FILE...]
//! ```
//!
//! As a server it serves `grpc.testing.TestService/UnaryCall`: it answers
//! itself, or, with `--next`, makes the same call to that server from its
//! handler (inside the call's span) and answers with its reply. As a client
//! it makes one UnaryCall inside a root span named `interop.root`. Both
//! bridge grpc-compio's `tracing` spans to OpenTelemetry with
//! `tracing-opentelemetry`, carry the context with `OtelPropagator`, and
//! append each finished span to `--spans` as a JSON line, as the Go peer
//! does.
//!
//! `check` reads the spans of every process and checks they make one trace:
//! one root, every span's parent among the spans, and each server call span
//! a child of the calling attempt's span in the other process.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::sync::Mutex;

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::service::CallType;
use grpc_compio::{Request, Response, Status};
use grpc_compio_interop::pb::test_service_client::TestServiceClient;
use grpc_compio_interop::pb::{SimpleRequest, SimpleResponse};
use grpc_compio_otel::OtelPropagator;
use opentelemetry::trace::{SpanId, TracerProvider as _};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
use tracing::Instrument;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;

const UNARY: &str = "/grpc.testing.TestService/UnaryCall";

/// Appends each span to a file as a JSON line.
#[derive(Debug)]
struct FileExporter(Mutex<File>);

impl FileExporter {
    fn write(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        let mut file = self.0.lock().unwrap_or_else(|e| e.into_inner());
        for span in batch {
            let parent = match span.parent_span_id {
                SpanId::INVALID => String::new(),
                id => id.to_string(),
            };
            let line = serde_json::json!({
                "name": span.name,
                "kind": format!("{:?}", span.span_kind).to_lowercase(),
                "trace_id": span.span_context.trace_id().to_string(),
                "span_id": span.span_context.span_id().to_string(),
                "parent_span_id": parent,
                "process": "grpc-compio",
            });
            writeln!(file, "{line}").map_err(|e| OTelSdkError::InternalFailure(e.to_string()))?;
        }
        file.flush()
            .map_err(|e| OTelSdkError::InternalFailure(e.to_string()))
    }
}

impl SpanExporter for FileExporter {
    fn export(&self, batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        let result = self.write(batch);
        async move { result }
    }
}

/// `tracing` bridged to OpenTelemetry, exporting to `spans`.
fn install(spans: &str) -> SdkTracerProvider {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(spans)
        .unwrap_or_else(|e| panic!("--spans={spans}: {e}"));
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(FileExporter(Mutex::new(file)))
        .build();
    let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("interop"));
    // grpc-compio's spans and events and the root span; not h2's internals.
    let targets = Targets::new()
        .with_target("grpc_compio", tracing::Level::DEBUG)
        .with_target("interop_tracepeer", tracing::Level::INFO);
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(layer.with_filter(targets)),
    )
    .expect("one subscriber");
    provider
}

fn propagator(name: &str) -> OtelPropagator {
    match name {
        "w3c" => OtelPropagator::new(),
        "bin" => OtelPropagator::new().w3c(false).grpc_trace_bin(true),
        other => panic!("unknown --propagator={other} (w3c or bin)"),
    }
}

/// UnaryCall, answered here or relayed to the next server.
struct Relay {
    next: Option<TestServiceClient<Channel>>,
}

impl NamedService for Relay {
    const NAME: &'static str = "grpc.testing.TestService";
}

impl Service for Relay {
    fn call_type(&self, method: &str) -> Option<CallType> {
        (method == UNARY).then_some(CallType::Unary)
    }

    async fn call(&self, call: Call) -> Status {
        if call.path() != UNARY {
            return Status::unimplemented("only UnaryCall");
        }
        let next = self.next.clone();
        let mut grpc = Grpc::new(ProstCodec::<SimpleResponse, SimpleRequest>::default());
        grpc.unary(call, |request: Request<SimpleRequest>| async move {
            match next {
                Some(next) => next
                    .unary_call(Request::new(request.into_inner()))
                    .await
                    .map(|r| Response::new(r.into_inner())),
                None => Ok(Response::new(SimpleResponse::default())),
            }
        })
        .await
    }
}

/// The flags after the mode, `--name=value`.
fn flags() -> HashMap<String, String> {
    std::env::args()
        .skip(2)
        .filter_map(|arg| {
            let flag = arg.strip_prefix("--")?;
            let (name, value) = flag.split_once('=').unwrap_or((flag, "true"));
            Some((name.to_owned(), value.to_owned()))
        })
        .collect()
}

#[derive(Debug, serde::Deserialize)]
struct Span {
    name: String,
    trace_id: String,
    span_id: String,
    parent_span_id: String,
    process: String,
}

/// Checks the spans in `files` make one trace across the processes.
fn check(files: &str) -> Result<(), String> {
    let mut spans = Vec::new();
    for file in files.split(',') {
        let text = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            spans.push(serde_json::from_str::<Span>(line).map_err(|e| format!("{line}: {e}"))?);
        }
    }
    let roots: Vec<_> = spans.iter().filter(|s| s.name == "interop.root").collect();
    let [root] = roots[..] else {
        return Err(format!("want one interop.root span, got {}", roots.len()));
    };
    if !root.parent_span_id.is_empty() {
        return Err("interop.root has a parent".into());
    }
    // Spans outside the call's trace (connections opened on their own) don't
    // take part.
    let trace: Vec<&Span> = spans
        .iter()
        .filter(|s| s.trace_id == root.trace_id)
        .collect();
    let by_id: HashMap<&str, &Span> = trace.iter().map(|s| (s.span_id.as_str(), *s)).collect();
    for span in &trace {
        if span.parent_span_id.is_empty() {
            if span.name != "interop.root" {
                return Err(format!("{} ({}) is a second root", span.name, span.process));
            }
        } else if !by_id.contains_key(span.parent_span_id.as_str()) {
            return Err(format!(
                "{} ({}): parent {} not found",
                span.name, span.process, span.parent_span_id
            ));
        }
    }
    let method = "grpc.testing.TestService.UnaryCall";
    let named = |prefix: &str| -> Vec<&&Span> {
        trace
            .iter()
            .filter(|s| s.name == format!("{prefix}.{method}"))
            .collect()
    };
    let (sent, attempts, received) = (named("Sent"), named("Attempt"), named("Recv"));
    if sent.len() != 2 || attempts.len() != 2 || received.len() != 2 {
        return Err(format!(
            "want 2 Sent, 2 Attempt and 2 Recv spans in the trace, got {}, {} and {}",
            sent.len(),
            attempts.len(),
            received.len()
        ));
    }
    for recv in received {
        let parent = by_id[recv.parent_span_id.as_str()];
        if !parent.name.starts_with("Attempt.") || parent.process == recv.process {
            return Err(format!(
                "{} ({}) has parent {} ({}), not the calling attempt in the other process",
                recv.name, recv.process, parent.name, parent.process
            ));
        }
    }
    for attempt in attempts {
        let parent = by_id[attempt.parent_span_id.as_str()];
        if !parent.name.starts_with("Sent.") {
            return Err(format!("{} has parent {}", attempt.name, parent.name));
        }
    }
    println!("one trace {} across {} spans", root.trace_id, trace.len());
    Ok(())
}

#[compio::main]
async fn main() {
    let mode = std::env::args().nth(1).unwrap_or_default();
    let flags = flags();
    let flag = |name: &str| flags.get(name).cloned().unwrap_or_default();
    if mode == "check" {
        if let Err(e) = check(&flag("spans")) {
            eprintln!("trace check failed: {e}");
            std::process::exit(1);
        }
        return;
    }
    let provider = install(&flag("spans"));
    let propagator = propagator(flags.get("propagator").map_or("w3c", String::as_str));
    match mode.as_str() {
        "server" => {
            let next = flags.get("next").map(|next| {
                let endpoint = Endpoint::from_shared(format!("http://{next}"))
                    .expect("--next")
                    .trace_propagator(propagator.clone());
                TestServiceClient::new(endpoint.connect_lazy())
            });
            let addr = format!("[::]:{}", flag("port")).parse().expect("--port");
            eprintln!("grpc-compio trace peer listening on {addr}");
            Server::builder()
                .listen(addr)
                .trace_propagator(propagator)
                .add_service(Relay { next })
                .serve()
                .await
                .expect("serve");
        }
        "client" => {
            let endpoint = Endpoint::from_shared(format!("http://{}", flag("server")))
                .expect("--server")
                .trace_propagator(propagator);
            let client = TestServiceClient::new(endpoint.connect_lazy());
            let root = tracing::info_span!("interop.root");
            let result = client
                .unary_call(Request::new(SimpleRequest::default()))
                .instrument(root)
                .await;
            drop(client);
            let _ = provider.force_flush();
            if let Err(status) = result {
                eprintln!("UnaryCall: {status}");
                std::process::exit(1);
            }
        }
        other => {
            eprintln!("unknown mode {other:?}: server, client or check");
            std::process::exit(2);
        }
    }
}
