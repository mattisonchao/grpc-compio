use opentelemetry::metrics::MeterProvider;

use super::*;

#[test]
fn names_follow_the_prometheus_exporters() {
    assert_eq!(
        family("grpc.client.attempt.duration", "s", false),
        "grpc_client_attempt_duration_seconds"
    );
    assert_eq!(
        family(
            "grpc.server.call.sent_total_compressed_message_size",
            "By",
            false
        ),
        "grpc_server_call_sent_total_compressed_message_size_bytes"
    );
    assert_eq!(
        family("grpc.client.attempt.started", "{attempt}", true),
        "grpc_client_attempt_started_total"
    );
}

#[test]
fn recorded_points_become_sorted_lines() {
    let metrics = Metrics::new();
    let counter = metrics
        .provider()
        .meter("grpc-compio-interop")
        .u64_counter("grpc.server.call.started")
        .with_unit("{call}")
        .build();
    counter.add(
        1,
        &[KeyValue::new(
            "grpc.method",
            "grpc.testing.TestService/EmptyCall",
        )],
    );
    assert_eq!(
        metrics.lines(),
        ["grpc_server_call_started_total|grpc_method=grpc.testing.TestService/EmptyCall"]
    );
}
