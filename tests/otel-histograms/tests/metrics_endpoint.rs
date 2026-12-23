//! The `/metrics` example of the http-server skill, compiled and run: data
//! slots with `OtelSlots` and a gRPC server with `OtelObserver`, and a
//! control slot whose `HttpServer` serves the Prometheus registry that
//! `opentelemetry-prometheus` and `HistogramCollector` fill. On compio.

#![cfg(not(compio_sim))]

#[path = "../../../crates/grpc-compio-otel/tests/common/mod.rs"]
mod common;

use std::net::SocketAddr;
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::server::{
    HttpBody, HttpServer, HttpService, Server, Slot, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::{Request, rt};
use grpc_compio_otel::{HistogramCollector, OtelObserver, OtelSlots};
use http::header::CONTENT_TYPE;
use http::{Response, StatusCode};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use prometheus::{Registry, TextEncoder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use common::{Codec, Svc, num};

// [example]
/// `/metrics`: the registry, in Prometheus's text format.
struct Metrics {
    registry: Registry,
}

impl HttpService for Metrics {
    async fn call(&self, _request: http::Request<HttpBody>) -> Response<HttpBody> {
        match TextEncoder::new().encode_to_string(&self.registry.gather()) {
            Ok(text) => Response::builder()
                .header(CONTENT_TYPE, "text/plain; version=0.0.4")
                .body(HttpBody::from(text))
                .expect("a valid response"),
            Err(_) => {
                let mut failed = Response::new(HttpBody::empty());
                *failed.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                failed
            }
        }
    }
}

/// The data slots, serving gRPC on `grpc_addr`, and the control slot,
/// serving `/metrics` on `http_addr`. The provider is kept, and given
/// back: dropping its last handle shuts it down, and the SDK's series
/// would stop.
fn serve(
    grpc_addr: SocketAddr,
    http_addr: SocketAddr,
) -> Result<(SlotsHandle, SlotHandle, SdkMeterProvider), Box<dyn std::error::Error>> {
    let registry = Registry::new();
    let exporter = opentelemetry_prometheus::exporter()
        .with_registry(registry.clone())
        .build()?;
    let provider = SdkMeterProvider::builder().with_reader(exporter).build();
    registry.register(Box::new(HistogramCollector::default()))?; // feature `prometheus`, patched SDK

    let data = Slots::new("data", 2)
        .observer(OtelSlots::new(&provider))
        .add_server({
            let provider = provider.clone();
            move |_slot| {
                Server::builder()
                    .listen(grpc_addr)
                    .observer(OtelObserver::new(&provider))
                    .add_service(Svc)
            }
        })
        .serve();

    let control = Slot::new("control")
        .add_server(move |_slot| {
            HttpServer::builder().listen(http_addr).add_service(
                "/metrics",
                Metrics {
                    registry: registry.clone(),
                },
            )
        })
        .serve();
    Ok((data, control, provider))
}
// [example]

/// `GET /metrics`, and the head and body of the answer.
async fn scrape(addr: SocketAddr) -> (String, String) {
    let mut tcp = rt::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(b"GET /metrics HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    tcp.flush().await.unwrap();
    let mut answer = Vec::new();
    tcp.read_to_end(&mut answer).await.unwrap();
    let answer = String::from_utf8(answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    (head.to_owned(), body.to_owned())
}

#[test]
fn metrics_reach_prometheus_through_an_http_server() {
    rt::block_on(async {
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let (data, control, _provider) = serve(any, any).unwrap();
        data.ready().await.unwrap();
        control.ready().await.unwrap();
        let (grpc, http) = (data.local_addrs()[0], control.local_addrs()[0]);
        let endpoint = Endpoint::from_shared(format!("http://{grpc}")).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        for i in 0..3 {
            client
                .unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
        }
        // The observer records a call's duration as the call ends, after
        // the client has its answer.
        let wanted = [
            // The exporter's counter, from the SDK.
            "grpc_server_call_started_total{",
            // HistogramCollector's histograms, from nanometer.
            "# TYPE grpc_server_call_duration_seconds histogram",
            "grpc_server_call_duration_seconds_bucket{",
            "grpc_server_call_sent_total_compressed_message_size_bytes_bucket{",
            // OtelSlots' gauges.
            "grpc_server_slot_connections",
        ];
        let mut body = String::new();
        for _ in 0..200 {
            let (head, scraped) = scrape(http).await;
            assert!(head.starts_with("HTTP/1.1 200"), "{head}");
            assert!(
                head.contains("content-type: text/plain; version=0.0.4"),
                "{head}"
            );
            body = scraped;
            if wanted.iter().all(|line| body.contains(line))
                && body.contains("grpc_method=\"test.Svc/Echo\"")
            {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        for line in wanted {
            let names: Vec<&str> = body.lines().filter(|l| l.starts_with("# TYPE")).collect();
            assert!(body.contains(line), "no {line} in:\n{names:#?}");
        }
        data.shutdown();
        control.shutdown();
        data.await.unwrap();
        control.await.unwrap();
    });
}
