//! The log recipes of the observability skill, end to end: call log
//! entries as JSON lines (`tracing-subscriber`), in a file
//! (`tracing-appender`) and as OpenTelemetry log records
//! (`opentelemetry-appender-tracing`), and a binary log file rebuilt from
//! the binary log's `grpc_log_entry`. Runs on compio and on compio-sim.

mod common;

use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use base64::Engine;
use common::{Codec, num, settle, start};
use grpc_compio::client::Grpc as Client;
use grpc_compio::server::Server;
use grpc_compio::{Request, rt};
use grpc_compio_logging::binarylog::BinaryLog;
use grpc_compio_logging::binarylog::pb::GrpcLogEntry;
use grpc_compio_logging::calllog::{CallLog, Config, Rule};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLoggerProvider};
use prost::Message as _;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;

/// The skill's binary log file layer, writing to `W`.
struct BinaryLogFile<W>(Mutex<W>);

impl<S: tracing::Subscriber, W: Write + Send + 'static> Layer<S> for BinaryLogFile<W> {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() != "grpc_compio::binarylog" {
            return;
        }
        struct Entry(Option<Vec<u8>>);
        impl tracing::field::Visit for Entry {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if field.name() == "grpc_log_entry" {
                    self.0 = base64::engine::general_purpose::STANDARD.decode(value).ok();
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        let mut entry = Entry(None);
        event.record(&mut entry);
        if let Some(bytes) = entry.0 {
            let mut out = self.0.lock().unwrap();
            let _ = out.write_all(&(bytes.len() as u32).to_be_bytes());
            let _ = out.write_all(&bytes);
        }
    }
}

/// A buffer the JSON formatter and the binary log layer write into.
#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Vec<u8>>>);

impl Write for Shared {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Shared {
    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

struct Outputs {
    json: Shared,
    file: PathBuf,
    otel: InMemoryLogExporter,
    binlog: Shared,
}

/// The call log's events, and the call spans they go to.
fn calllog_only() -> Targets {
    Targets::new()
        .with_target("grpc_compio::calllog", tracing::Level::INFO)
        .with_target("grpc_compio::trace", tracing::Level::INFO)
}

/// Every recipe's subscriber at once, installed once for the process.
fn outputs() -> &'static Outputs {
    static OUTPUTS: OnceLock<Outputs> = OnceLock::new();
    OUTPUTS.get_or_init(|| {
        let json = Shared::default();
        let binlog = Shared::default();
        let dir = std::env::temp_dir().join(format!("grpc-compio-recipes-{}", std::process::id()));
        let file = dir.join("calls.log");
        let appender = rt::on_the_real_disk(|| tracing_appender::rolling::never(&dir, "calls.log"));
        let otel = InMemoryLogExporter::default();
        let provider = SdkLoggerProvider::builder()
            .with_simple_exporter(otel.clone())
            .build();
        let writer = json.clone();
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(move || writer.clone())
                    .with_filter(calllog_only()),
            )
            .with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(appender)
                    .with_filter(calllog_only()),
            )
            .with(OpenTelemetryTracingBridge::new(&provider).with_filter(calllog_only()))
            .with(BinaryLogFile(Mutex::new(binlog.clone())))
            .init();
        // The provider must outlive the test.
        std::mem::forget(provider);
        Outputs {
            json,
            file,
            otel,
            binlog,
        }
    })
}

/// The entries of a binary log file.
fn read_binlog(mut data: &[u8]) -> Vec<GrpcLogEntry> {
    let mut entries = Vec::new();
    while !data.is_empty() {
        let (len, rest) = data.split_at(4);
        let len = u32::from_be_bytes(len.try_into().unwrap()) as usize;
        entries.push(GrpcLogEntry::decode(&rest[..len]).unwrap());
        data = &rest[len..];
    }
    entries
}

#[test]
fn every_recipe_gets_every_entry() {
    let out = outputs();
    rt::test(|| async move {
        out.json.take();
        out.binlog.take();
        out.otel.reset();
        let file_start =
            rt::on_the_real_disk(|| std::fs::read(&out.file).unwrap_or_default()).len();

        let server = start(
            Server::builder()
                .observer(CallLog::new(Config::new().server(Rule::all())))
                .observer(BinaryLog::new("*".parse().unwrap())),
        )
        .await;
        let channel = server.channel();
        Client::new(channel.clone())
            .unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();

        // Six entries for the call: header, message, half-close, header,
        // message, trailer.
        settle(|| read_binlog(&out.binlog.0.lock().unwrap()).len() >= 6).await;
        let lines: Vec<serde_json::Value> = String::from_utf8(out.json.take())
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let kinds: Vec<_> = lines
            .iter()
            .map(|l| l["fields"]["message"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "client_header",
                "client_message",
                "client_half_close",
                "server_header",
                "server_message",
                "server_trailer"
            ]
        );
        for line in &lines {
            assert_eq!(line["target"], "grpc_compio::calllog");
            assert_eq!(line["span"]["name"], "grpc.server", "{line}");
            assert_eq!(line["fields"]["logger"], "SERVER");
        }
        assert_eq!(lines[5]["fields"]["status_code"], "OK");

        // The same lines in the file.
        let file = rt::on_the_real_disk(|| std::fs::read(&out.file).unwrap());
        let in_file = String::from_utf8(file[file_start..].to_vec()).unwrap();
        assert_eq!(in_file.lines().count(), 6, "{in_file}");

        // OpenTelemetry log records, the fields as attributes.
        let records = out.otel.get_emitted_logs().unwrap();
        assert_eq!(records.len(), 6);
        for log in &records {
            let record = &log.record;
            assert_eq!(
                record.target().map(|t| t.as_ref()),
                Some("grpc_compio::calllog")
            );
            let keys: Vec<_> = record.attributes_iter().map(|(k, _)| k.as_str()).collect();
            assert!(keys.contains(&"call_id"), "{keys:?}");
        }

        // The binary log file decodes, one call numbered from 1.
        let entries = read_binlog(&out.binlog.take());
        assert_eq!(entries.len(), 6);
        let seq: Vec<_> = entries.iter().map(|e| e.sequence_id_within_call).collect();
        assert_eq!(seq, [1, 2, 3, 4, 5, 6]);

        channel.close();
        server.shutdown().await;
    });
}
