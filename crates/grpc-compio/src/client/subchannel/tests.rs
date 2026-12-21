use std::sync::Arc;

use super::*;
use crate::credentials::SecurityLevel;
use crate::metrics::TestRecorder;

#[test]
fn security_levels() {
    assert_eq!(security_label(SecurityLevel::NoSecurity), "none");
    assert_eq!(
        security_label(SecurityLevel::IntegrityOnly),
        "integrity_only"
    );
    assert_eq!(
        security_label(SecurityLevel::PrivacyAndIntegrity),
        "privacy_and_integrity"
    );
}

#[test]
fn records_each_metric_with_its_labels() {
    let recorder = Arc::new(TestRecorder::default());
    let metrics = SubchannelMetrics {
        scope: MetricsScope::new(recorder.clone(), "xds:///svc"),
        labels: SubchannelLabels {
            backend_service: "c1".into(),
            locality: "l1".into(),
        },
        security_level: "privacy_and_integrity",
    };
    metrics.record(ConnMetric::ConnectFailed);
    metrics.record(ConnMetric::Connected);
    metrics.record(ConnMetric::Disconnected(Disconnect::Reset));
    let records: Vec<_> = recorder
        .take()
        .into_iter()
        .map(|r| (r.name, r.value, r.optional_labels))
        .collect();
    let s = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        records,
        [
            (
                "grpc.subchannel.connection_attempts_failed",
                1.0,
                s(&["c1", "l1"])
            ),
            (
                "grpc.subchannel.connection_attempts_succeeded",
                1.0,
                s(&["c1", "l1"])
            ),
            (
                "grpc.subchannel.open_connections",
                1.0,
                s(&["privacy_and_integrity", "c1", "l1"])
            ),
            (
                "grpc.subchannel.disconnections",
                1.0,
                s(&["c1", "l1", "connection reset"])
            ),
            (
                "grpc.subchannel.open_connections",
                -1.0,
                s(&["privacy_and_integrity", "c1", "l1"])
            ),
        ]
    );
    // Without a recorder: nothing.
    SubchannelMetrics::default().record(ConnMetric::Connected);
}
