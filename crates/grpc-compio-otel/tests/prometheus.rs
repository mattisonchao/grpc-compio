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

/// The value of every sample of `family` whose labels contain `labels`.
fn samples<'a>(body: &'a str, family: &str, labels: &str) -> Vec<(&'a str, f64)> {
    body.lines()
        .filter(|line| line.starts_with(&format!("{family}{{")) && line.contains(labels))
        .map(|line| {
            let (series, value) = line.rsplit_once(' ').unwrap();
            (series, value.parse().unwrap())
        })
        .collect()
}

/// A per-slot server's metrics: per-slot gauges and `grpc_slot_info` on
/// every scrape, and the call metrics' per-slot series summing to the
/// totals a plain scrape gives.
#[test]
fn per_slot_series_sum_to_the_totals() {
    use grpc_compio::routing::Slot;
    use grpc_compio::server::PerSlot;
    use grpc_compio_otel::{MetricsQuery, OtelMetrics};

    let endpoint = MetricsEndpoint::new();
    let provider = SdkMeterProvider::builder()
        .with_reader(endpoint.reader())
        .build();
    let meter = provider.meter("grpc-compio");
    let factory = {
        let meter = meter.clone();
        move |slot: Slot| {
            [Server::builder()
                .listen("127.0.0.1:0".parse().unwrap())
                .observer(OtelObserver::new(&meter).slot(&slot))
                .add_service(Svc)]
        }
    };
    let server = PerSlot::new(2).serve(factory).unwrap();
    let metrics = OtelMetrics::builder().build(&meter);
    metrics.per_slot(server.stats());
    let addr = server.local_addr().unwrap();
    rt::block_on(async move {
        // A connection per call, so the kernel spreads them over the slots.
        for i in 0..20 {
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let client = Client::new(endpoint.connect_lazy());
            client
                .unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            client.inner().close();
        }
    });
    let started = "grpc_server_call_started_total";
    let echo = "grpc_method=\"test.Svc/Echo\"";

    let totals = endpoint.render(&MetricsQuery::new());
    let total = samples(&totals, started, echo);
    assert_eq!(total.len(), 1, "one series without grpc_slot: {totals}");
    assert_eq!(total[0].1, 20.0, "{totals}");
    for slot in ["0", "1"] {
        let slot = format!("grpc_slot=\"{slot}\"");
        assert_eq!(
            samples(&totals, "grpc_slot_info", &slot).len(),
            1,
            "{totals}"
        );
        assert_eq!(
            samples(&totals, "grpc_server_slot_connections", &slot).len(),
            1,
            "{totals}"
        );
        assert_eq!(
            samples(&totals, "grpc_server_slot_calls_in_flight", &slot).len(),
            1,
            "{totals}"
        );
        assert_eq!(
            samples(&totals, "grpc_server_slot_routed_in_total", &slot),
            [(
                format!("grpc_server_slot_routed_in_total{{{slot}}}").as_str(),
                0.0
            )],
            "nothing routes: {totals}"
        );
    }
    // Unpinned: no cpu label.
    assert!(!totals.contains("cpu="), "{totals}");

    let per_slot = endpoint.render(&MetricsQuery::new().per_slot(true));
    let series = samples(&per_slot, started, echo);
    assert!(
        series.iter().all(|(name, _)| name.contains("grpc_slot=")),
        "{per_slot}"
    );
    let sum: f64 = series.iter().map(|(_, value)| value).sum();
    assert_eq!(sum, 20.0, "{per_slot}");
    let durations: f64 = samples(&per_slot, "grpc_server_call_duration_seconds_count", echo)
        .iter()
        .map(|(_, value)| value)
        .sum();
    assert_eq!(durations, 20.0, "{per_slot}");

    server.shutdown();
    server.join().unwrap();
}

/// `grpc_slot_info` names the CPU a pinned slot runs on.
#[cfg(target_os = "linux")]
#[test]
fn slot_info_names_the_pinned_cpu() {
    use grpc_compio::server::{PerSlot, SlotPlacement};
    use grpc_compio_otel::{MetricsQuery, OtelMetrics};

    let endpoint = MetricsEndpoint::new();
    let provider = SdkMeterProvider::builder()
        .with_reader(endpoint.reader())
        .build();
    let server = PerSlot::new(1)
        .slot_placement(SlotPlacement::Spread)
        .serve(|_slot| {
            [Server::builder()
                .listen("127.0.0.1:0".parse().unwrap())
                .add_service(Svc)]
        })
        .unwrap();
    let cpu = server.cpus()[0].expect("pinned");
    let metrics = OtelMetrics::builder().build(&provider.meter("grpc-compio"));
    metrics.per_slot(server.stats());
    let body = endpoint.render(&MetricsQuery::new().names(["grpc_slot_info"]));
    assert_eq!(
        body,
        format!(
            "# HELP grpc_slot_info The CPU each slot of a per-slot server is pinned to.\n\
             # TYPE grpc_slot_info gauge\n\
             grpc_slot_info{{cpu=\"{cpu}\",grpc_slot=\"0\"}} 1\n"
        )
    );
    server.shutdown();
    server.join().unwrap();
}
