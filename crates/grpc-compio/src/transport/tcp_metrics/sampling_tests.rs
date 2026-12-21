//! What one `TCP_INFO` sample records, from samples made up here: fields
//! the kernel may leave out, and retransmits still pending at close.

use std::sync::Arc;

use super::*;
use crate::metrics::{TCP_MIN_RTT, TCP_RECURRING_RETRANSMITS, TestRecorder};
use crate::rt::tcp_info::TcpInfo;

const LABELS: [&str; 4] = ["127.0.0.1", "1", "127.0.0.1", "2"];

/// A sample with `retransmits` pending and nothing else measured.
fn info(retransmits: u8) -> TcpInfo {
    TcpInfo {
        retransmits,
        total_retrans: 0,
        min_rtt: None,
        data_segs_out: None,
        delivery_rate: None,
        bytes_sent: None,
        bytes_retrans: None,
        dsack_dups: None,
    }
}

fn recording() -> (Arc<TestRecorder>, MetricsScope) {
    let recorder = Arc::new(TestRecorder::default());
    let scope = MetricsScope::new(recorder.clone(), "");
    (recorder, scope)
}

/// A sample without a minimum RTT records none.
#[test]
fn a_sample_without_min_rtt_records_none() {
    let (recorder, scope) = recording();
    let sampling = Sampling::new();
    sampling.record(&scope, &LABELS, info(0), false);
    assert!(recorder.of(TCP_MIN_RTT.name).is_empty());
    sampling.record(
        &scope,
        &LABELS,
        TcpInfo {
            min_rtt: Some(Duration::from_millis(2)),
            ..info(0)
        },
        false,
    );
    assert_eq!(recorder.sum(TCP_MIN_RTT.name), 0.002);
}

/// Retransmits still pending are counted at close only.
#[test]
fn pending_retransmits_are_counted_at_close() {
    for (retransmits, close, want) in [(3, false, 0.0), (0, true, 0.0), (3, true, 3.0)] {
        let (recorder, scope) = recording();
        Sampling::new().record(&scope, &LABELS, info(retransmits), close);
        assert_eq!(
            recorder.sum(TCP_RECURRING_RETRANSMITS.name),
            want,
            "{retransmits} pending, close {close}"
        );
    }
}
