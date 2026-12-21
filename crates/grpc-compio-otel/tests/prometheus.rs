//! The admin server's `/metrics` after real calls: A66's series, with
//! methods the server doesn't register labelled `other`.
#![cfg(feature = "prometheus")]

mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, rt};
use grpc_compio_otel::{MetricsEndpoint, OtelObserver, serve_metrics};
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;

/// `GET path` on the admin server at `addr`: the response body.
fn get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    write!(stream, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    body.to_owned()
}

#[test]
fn a_scrape_after_calls_shows_their_series() {
    let endpoint = MetricsEndpoint::new();
    let provider = SdkMeterProvider::builder()
        .with_reader(endpoint.reader())
        .build();
    let admin = serve_metrics("127.0.0.1:0".parse().unwrap(), endpoint.clone()).unwrap();
    let meter = provider.meter("grpc-compio");
    rt::test(move || {
        let meter = meter.clone();
        async move {
            let server = start(Server::builder().observer(OtelObserver::new(&meter))).await;
            let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
            let client = Client::new(endpoint.connect_lazy());
            for i in 0..2 {
                client
                    .unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap();
            }
            let error = client
                .unary(Request::new(num(0)), "/test.Svc/Nope", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::Unimplemented);
            client.inner().close();
            server.shutdown().await;
        }
    });
    let body = get(admin.local_addr(), "/metrics");
    let started = "grpc_server_call_started_total";
    assert!(
        body.contains(&format!("{started}{{grpc_method=\"test.Svc/Echo\"}} 2\n")),
        "{body}"
    );
    // Not a registered method: `other` (gRFC A66), never the name sent.
    assert!(
        body.contains(&format!("{started}{{grpc_method=\"other\"}} 1\n")),
        "{body}"
    );
    assert!(!body.contains("Nope"), "{body}");
    assert!(
        body.contains(
            "grpc_server_call_duration_seconds_count{grpc_method=\"test.Svc/Echo\",grpc_status=\"OK\"} 2\n"
        ),
        "{body}"
    );
    // A selected family only.
    let one = get(
        admin.local_addr(),
        "/metrics?name[]=grpc_server_call_started_total",
    );
    assert!(
        one.starts_with("# HELP grpc_server_call_started_total "),
        "{one}"
    );
    assert!(!one.contains("duration"), "{one}");
    admin.shutdown();
}
