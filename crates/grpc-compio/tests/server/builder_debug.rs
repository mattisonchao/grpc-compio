//! The server builder's `Debug`: a metrics recorder shows by name.

use std::sync::Arc;

use grpc_compio::metrics::{MetricDescriptor, MetricsRecorder};
use grpc_compio::server::Server;

/// Discards every metric.
struct Discard;

impl MetricsRecorder for Discard {
    fn add_counter(&self, _: &MetricDescriptor, _: u64, _: &[&str], _: &[&str]) {}
    fn record_histogram(&self, _: &MetricDescriptor, _: f64, _: &[&str], _: &[&str]) {}
    fn record_gauge(&self, _: &MetricDescriptor, _: i64, _: &[&str], _: &[&str]) {}
}

#[test]
fn a_metrics_recorder_shows_in_the_servers_debug() {
    let server = Server::builder().metrics_recorder(Arc::new(Discard));
    let debug = format!("{server:?}");
    assert!(debug.contains("MetricsRecorder"), "{debug}");
}
