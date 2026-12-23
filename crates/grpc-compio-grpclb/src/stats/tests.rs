use grpc_compio::client::__internal::CallEnd;

use super::*;

#[test]
fn counts_started_finished_and_dropped_calls() {
    let stats = Stats::default();
    assert!(is_zero(&stats.take()));
    let call = |end: Option<CallEnd>| {
        let mut tracker = CallTracker::default();
        stats.start(&mut tracker);
        if let Some(end) = end {
            tracker.finish_with(end);
        }
    };
    // A call with no outcome yet counts as started only.
    call(None);
    call(Some(CallEnd::sent(true, true)));
    call(Some(CallEnd::sent(false, false)));
    call(Some(CallEnd::not_sent()));
    let (a, b): (Rc<str>, Rc<str>) = ("a".into(), "b".into());
    stats.drop_call(&b);
    stats.drop_call(&a);
    stats.drop_call(&b);
    let report = stats.take();
    assert_eq!(report.num_calls_started, 7);
    assert_eq!(report.num_calls_finished, 6);
    assert_eq!(report.num_calls_finished_with_client_failed_to_send, 1);
    assert_eq!(report.num_calls_finished_known_received, 1);
    let drops: Vec<(&str, i64)> = report
        .calls_finished_with_drop
        .iter()
        .map(|d| (d.load_balance_token.as_str(), d.num_calls))
        .collect();
    assert_eq!(drops, [("a", 1), ("b", 2)]);
    assert!(!is_zero(&report));
    assert!(is_zero(&stats.take()), "reset");
}

#[test]
fn counts_saturate() {
    assert_eq!(count(u64::MAX), i64::MAX);
    assert_eq!(count(3), 3);
}
