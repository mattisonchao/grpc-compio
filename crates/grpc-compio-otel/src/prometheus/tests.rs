use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};

use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;

use super::admin::{read_head, respond};
use super::text::{escape_help, escape_label_value, label_name, metric_name, number};
use super::*;

/// An endpoint registered on a provider of its own.
fn registered() -> (MetricsEndpoint, SdkMeterProvider) {
    let endpoint = MetricsEndpoint::new();
    let provider = SdkMeterProvider::builder()
        .with_reader(endpoint.reader())
        .build();
    (endpoint, provider)
}

#[test]
fn every_kind_renders_sorted_and_escaped() {
    let (endpoint, provider) = registered();
    let meter = provider.meter("test");
    let calls = meter
        .u64_counter("grpc.server.call.started")
        .with_description("Calls \\ started\nso far")
        .with_unit("{call}")
        .build();
    calls.add(2, &[KeyValue::new("grpc.method", "b/\"quoted\"\\\n")]);
    calls.add(1, &[KeyValue::new("grpc.method", "a")]);
    let open = meter.i64_up_down_counter("open").build();
    open.add(-3, &[]);
    let level = meter.f64_gauge("level").with_unit("By").build();
    level.record(1.5, &[KeyValue::new("9 bad.key", "v")]);
    let duration = meter
        .f64_histogram("grpc.server.call.duration")
        .with_unit("s")
        .with_boundaries(vec![0.5, 1.0])
        .build();
    duration.record(0.25, &[]);
    duration.record(0.5, &[]);
    duration.record(4.0, &[]);
    let expected = "\
# TYPE grpc_server_call_duration_seconds histogram
grpc_server_call_duration_seconds_bucket{le=\"0.5\"} 2
grpc_server_call_duration_seconds_bucket{le=\"1\"} 2
grpc_server_call_duration_seconds_bucket{le=\"+Inf\"} 3
grpc_server_call_duration_seconds_sum 4.75
grpc_server_call_duration_seconds_count 3
# HELP grpc_server_call_started_total Calls \\\\ started\\nso far
# TYPE grpc_server_call_started_total counter
grpc_server_call_started_total{grpc_method=\"a\"} 1
grpc_server_call_started_total{grpc_method=\"b/\\\"quoted\\\"\\\\\\n\"} 2
# TYPE level_bytes gauge
level_bytes{_9_bad_key=\"v\"} 1.5
# TYPE open gauge
open -3
";
    let rendered = endpoint.render(&MetricsQuery::new());
    assert_eq!(rendered, expected, "{rendered}");
    // The same metrics render the same way.
    assert_eq!(endpoint.render(&MetricsQuery::new()), expected);
}

#[test]
fn names_select_families() {
    let (endpoint, provider) = registered();
    let meter = provider.meter("test");
    meter.u64_counter("a").build().add(1, &[]);
    meter.u64_counter("b").build().add(1, &[]);
    meter.u64_counter("c").build().add(1, &[]);
    let rendered = endpoint.render(&MetricsQuery::new().names(["a_total", "c_total"]));
    assert_eq!(
        rendered,
        "# TYPE a_total counter\na_total 1\n# TYPE c_total counter\nc_total 1\n"
    );
}

#[test]
fn series_of_slots_are_summed_unless_asked() {
    let (endpoint, provider) = registered();
    let meter = provider.meter("test");
    let duration = meter.f64_histogram("d").with_boundaries(vec![1.0]).build();
    let started = meter.u64_counter("s").build();
    let connections = meter
        .i64_up_down_counter("grpc.server.slot.connections")
        .build();
    for slot in ["0", "1"] {
        let attrs = [KeyValue::new("grpc.slot", slot), KeyValue::new("m", "x")];
        duration.record(0.5, &attrs);
        started.add(2, &attrs);
        connections.add(1, &[KeyValue::new("grpc.slot", slot)]);
    }
    let totals = endpoint.render(&MetricsQuery::new());
    assert!(
        totals.contains("d_bucket{m=\"x\",le=\"1\"} 2\n"),
        "{totals}"
    );
    assert!(totals.contains("d_count{m=\"x\"} 2\n"), "{totals}");
    assert!(totals.contains("s_total{m=\"x\"} 4\n"), "{totals}");
    // The per-slot metrics keep their slot.
    assert!(
        totals.contains("grpc_server_slot_connections{grpc_slot=\"0\"} 1\n"),
        "{totals}"
    );
    assert!(
        totals.contains("grpc_server_slot_connections{grpc_slot=\"1\"} 1\n"),
        "{totals}"
    );

    let per_slot = endpoint.render(&MetricsQuery::new().per_slot(true));
    for slot in ["0", "1"] {
        assert!(
            per_slot.contains(&format!("s_total{{grpc_slot=\"{slot}\",m=\"x\"}} 2\n")),
            "{per_slot}"
        );
        assert!(
            per_slot.contains(&format!("d_count{{grpc_slot=\"{slot}\",m=\"x\"}} 1\n")),
            "{per_slot}"
        );
    }
}

#[test]
fn an_unregistered_endpoint_renders_nothing() {
    assert_eq!(MetricsEndpoint::new().render(&MetricsQuery::new()), "");
    let endpoint = MetricsEndpoint::default();
    assert!(format!("{endpoint:?}").contains("ready: false"));
    assert!(format!("{:?}", endpoint.reader()).starts_with("MetricsReader"));
}

#[test]
fn the_reader_passes_through() {
    let (endpoint, provider) = registered();
    provider.force_flush().unwrap();
    provider.shutdown().unwrap();
    // Shut down: nothing to collect.
    assert_eq!(endpoint.render(&MetricsQuery::new()), "");
}

#[test]
fn query_strings_parse() {
    let query = MetricsQuery::from_query_string(
        "name%5B%5D=a_total&name[]=b+c&name=d%2&per_slot=1&other=x&&flag",
    );
    assert_eq!(query.names, ["a_total", "b c", "d%2"]);
    assert!(query.per_slot);
    assert!(!MetricsQuery::from_query_string("per_slot=no").per_slot);
    assert!(MetricsQuery::from_query_string("per_slot=true").per_slot);
}

#[test]
fn names_follow_prometheus_rules() {
    assert_eq!(metric_name("a.b", "s"), "a_b_seconds");
    assert_eq!(metric_name("a", "ms"), "a_milliseconds");
    assert_eq!(metric_name("a", "us"), "a_microseconds");
    assert_eq!(metric_name("a", "ns"), "a_nanoseconds");
    assert_eq!(metric_name("a_bytes", "By"), "a_bytes");
    assert_eq!(metric_name("a", "1"), "a");
    assert_eq!(metric_name("a", "{call}"), "a");
    assert_eq!(metric_name("a", "KiBy"), "a_KiBy");
    assert_eq!(metric_name("ns:a", "m/s"), "ns:a_m_s");
    assert_eq!(label_name("grpc.method"), "grpc_method");
    assert_eq!(label_name("a:b"), "a_b");
    assert_eq!(escape_label_value("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    assert_eq!(escape_help("a\\b\nc\"d"), "a\\\\b\\nc\"d");
}

fn text(response: Vec<u8>) -> String {
    String::from_utf8(response).unwrap()
}

#[test]
fn requests_are_answered_by_path_and_method() {
    let endpoint = MetricsEndpoint::new();
    let live = text(respond("GET /live HTTP/1.1\r\n", &endpoint));
    assert!(live.starts_with("HTTP/1.1 200 OK\r\n"), "{live}");
    assert!(live.ends_with("\r\n\r\nok\n"), "{live}");
    let not_ready = text(respond("GET /ready HTTP/1.1\r\n", &endpoint));
    assert!(not_ready.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
    endpoint.set_ready(true);
    assert!(endpoint.is_ready());
    let ready = text(respond("GET /ready HTTP/1.1\r\n", &endpoint));
    assert!(ready.starts_with("HTTP/1.1 200 OK\r\n"));
    // HEAD: the head alone, with the body's length.
    let head = text(respond("HEAD /live HTTP/1.1\r\n", &endpoint));
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"));
    assert!(head.contains("Content-Length: 3\r\n"));
    assert!(head.ends_with("\r\n\r\n"), "{head}");
    let metrics = text(respond(
        "HEAD /metrics?per_slot=true HTTP/1.1\r\n",
        &endpoint,
    ));
    assert!(metrics.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"));
    let post = text(respond("POST /ready HTTP/1.1\r\n", &endpoint));
    assert!(post.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
    assert!(post.contains("Allow: GET, HEAD\r\n"));
    let missing = text(respond("GET /nope HTTP/1.1\r\n", &endpoint));
    assert!(missing.starts_with("HTTP/1.1 404 Not Found\r\n"));
    assert!(missing.ends_with("not found\n"));
    let bad = text(respond("\r\n", &endpoint));
    assert!(bad.starts_with("HTTP/1.1 400 Bad Request\r\n"));
}

/// Sends `request` to `admin` and reads the whole response.
fn exchange(admin: &AdminServer, request: &[u8]) -> String {
    let mut stream = TcpStream::connect(admin.local_addr()).unwrap();
    stream.write_all(request).unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[test]
fn the_admin_server_serves_over_tcp() {
    let (endpoint, provider) = registered();
    provider
        .meter("test")
        .u64_counter("hits")
        .build()
        .add(7, &[]);
    let admin = serve_metrics("127.0.0.1:0".parse().unwrap(), endpoint.clone()).unwrap();
    let metrics = exchange(
        &admin,
        b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nAccept: */*\r\n\r\n",
    );
    assert!(metrics.starts_with("HTTP/1.1 200 OK\r\n"), "{metrics}");
    assert!(metrics.ends_with("hits_total 7\n"), "{metrics}");
    // A request with a bare LF and no headers, and one that ends early.
    let ready = exchange(&admin, b"GET /ready HTTP/1.0\n\n");
    assert!(ready.starts_with("HTTP/1.1 503"), "{ready}");
    let early = exchange(&admin, b"GET /live HTTP/1.1\r\n");
    assert!(early.starts_with("HTTP/1.1 200"), "{early}");
    // A client that connects and says nothing doesn't stop the server.
    drop(TcpStream::connect(admin.local_addr()).unwrap());
    assert!(exchange(&admin, b"GET /live HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 200"));
    let addr = admin.local_addr();
    admin.shutdown();
    assert!(TcpStream::connect(addr).is_err(), "stopped");
}

#[test]
fn dropping_the_admin_server_stops_it() {
    let admin = serve_metrics("127.0.0.1:0".parse().unwrap(), MetricsEndpoint::new()).unwrap();
    let addr = admin.local_addr();
    drop(admin);
    assert!(TcpStream::connect(addr).is_err(), "stopped");
}

#[test]
fn a_port_in_use_is_a_bind_error() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let error = serve_metrics(taken.local_addr().unwrap(), MetricsEndpoint::new()).unwrap_err();
    assert!(
        matches!(error, grpc_compio::transport::Error::Bind { .. }),
        "{error:?}"
    );
}

#[test]
fn a_head_is_read_up_to_its_limit() {
    let mut long = b"GET /live HTTP/1.1\r\n".to_vec();
    for _ in 0..1000 {
        long.extend_from_slice(b"X-Padding: aaaaaaaaaaaaaaaaaaaa\r\n");
    }
    long.extend_from_slice(b"\r\nbody");
    let mut reader = std::io::Cursor::new(&long);
    assert_eq!(read_head(&mut reader).unwrap(), "GET /live HTTP/1.1\r\n");
    let read = usize::try_from(reader.position()).unwrap();
    assert!(read < long.len() - 1000, "stopped early, at {read}");
    let mut short = std::io::Cursor::new(b"GET / HTTP/1.1\r\nA: b\r\n\r\nbody".to_vec());
    read_head(&mut short).unwrap();
    assert_eq!(short.position(), 24, "stops at the blank line");
}

#[test]
fn odd_kinds_and_aggregations_render() {
    // The SDK drops values that aren't finite; the format has words for them.
    assert_eq!(number(f64::NAN), "NaN");
    assert_eq!(number(f64::INFINITY), "+Inf");
    assert_eq!(number(f64::NEG_INFINITY), "-Inf");
    assert_eq!(number(-2.5), "-2.5");
    use opentelemetry_sdk::metrics::{Aggregation, Instrument, Stream};
    let endpoint = MetricsEndpoint::new();
    let provider = SdkMeterProvider::builder()
        .with_reader(endpoint.reader())
        .with_view(|instrument: &Instrument| {
            (instrument.name() == "exp").then(|| {
                Stream::builder()
                    .with_aggregation(Aggregation::Base2ExponentialHistogram {
                        max_size: 160,
                        max_scale: 20,
                        record_min_max: true,
                    })
                    .build()
                    .expect("a valid stream")
            })
        })
        .build();
    let meter = provider.meter("test");
    // An exponential histogram has no Prometheus text form: skipped.
    meter.f64_histogram("exp").build().record(1.0, &[]);
    // Two instruments with one Prometheus name and different kinds: the
    // first (in the SDK's order) wins, and the other is left out.
    meter.u64_counter("clash").build().add(1, &[]);
    meter.f64_gauge("clash_total").build().record(2.0, &[]);
    let rendered = endpoint.render(&MetricsQuery::new());
    assert!(!rendered.contains("exp"), "{rendered}");
    assert_eq!(
        rendered.matches("# TYPE clash_total").count(),
        1,
        "{rendered}"
    );
    // The reader collects as the SDK asks it to.
    let mut metrics = opentelemetry_sdk::metrics::data::ResourceMetrics::default();
    opentelemetry_sdk::metrics::reader::MetricReader::collect(&endpoint.reader(), &mut metrics)
        .expect("registered");
    assert!(metrics.scope_metrics().next().is_some());
}
