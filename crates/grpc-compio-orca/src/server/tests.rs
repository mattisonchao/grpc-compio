use super::*;

#[test]
fn call_recorder_ignores_values_out_of_range() {
    let r = CallMetricRecorder::new();
    r.record_cpu_utilization(-1.0)
        .record_memory_utilization(1.5)
        .record_application_utilization(f64::NAN)
        .record_qps(-3.0)
        .record_eps(f64::INFINITY)
        .record_utilization("disk", 2.0)
        .record_request_cost("db", f64::NAN)
        .record_named_metric("q", f64::NAN);
    assert_eq!(r.report(), OrcaLoadReport::default());

    r.record_cpu_utilization(1.7)
        .record_memory_utilization(0.6)
        .record_application_utilization(2.5)
        .record_qps(120.0)
        .record_eps(1.5)
        .record_utilization("disk", 0.4)
        .record_request_cost("db", -4.0)
        .record_named_metric("q", 9.0);
    let report = r.report();
    assert_eq!(report.cpu_utilization, 1.7);
    assert_eq!(report.mem_utilization, 0.6);
    assert_eq!(report.application_utilization, 2.5);
    assert_eq!(report.rps_fractional, 120.0);
    assert_eq!(report.eps, 1.5);
    assert_eq!(report.utilization["disk"], 0.4);
    assert_eq!(report.request_cost["db"], -4.0);
    assert_eq!(report.named_metrics["q"], 9.0);
    assert!(format!("{r:?}").contains("CallMetricRecorder"));

    // Recording again replaces.
    r.record_cpu_utilization(0.1).record_request_cost("db", 1.0);
    assert_eq!(r.report().cpu_utilization, 0.1);
    assert_eq!(r.report().request_cost["db"], 1.0);
}

#[test]
fn clones_share_one_report() {
    let r = CallMetricRecorder::new();
    r.clone().record_qps(5.0);
    assert_eq!(r.report().rps_fractional, 5.0);
    assert_eq!(r.take().rps_fractional, 5.0);
    assert_eq!(r.report(), OrcaLoadReport::default());
}

#[test]
fn server_recorder_sets_and_clears() {
    let s = ServerMetricRecorder::new();
    s.set_cpu_utilization(-0.1);
    s.set_memory_utilization(1.1);
    s.set_named_utilization("disk", -1.0);
    assert_eq!(s.report(), OrcaLoadReport::default());

    s.set_cpu_utilization(0.5);
    s.set_memory_utilization(0.25);
    s.set_application_utilization(3.0);
    s.set_qps(10.0);
    s.set_eps(0.5);
    s.set_named_utilization("disk", 0.75);
    let report = s.report();
    assert_eq!(
        (
            report.cpu_utilization,
            report.mem_utilization,
            report.application_utilization,
            report.rps_fractional,
            report.eps,
            report.utilization["disk"],
        ),
        (0.5, 0.25, 3.0, 10.0, 0.5, 0.75)
    );

    s.set_all_named_utilization([("a".to_owned(), 0.1), ("b".to_owned(), 7.0)]);
    assert_eq!(s.report().utilization.len(), 1, "rejected as a whole");
    s.set_all_named_utilization([("a".to_owned(), 0.1), ("b".to_owned(), 0.2)]);
    assert_eq!(s.report().utilization.len(), 2);
    s.clear_named_utilization("a");
    assert_eq!(s.report().utilization.keys().collect::<Vec<_>>(), ["b"]);

    s.clear_cpu_utilization();
    s.clear_memory_utilization();
    s.clear_application_utilization();
    s.clear_qps();
    s.clear_eps();
    s.clear_named_utilization("b");
    assert_eq!(s.report(), OrcaLoadReport::default());
    assert!(format!("{s:?}").contains("ServerMetricRecorder"));
}

#[test]
fn local_copy_follows_updates_from_other_threads() {
    let s = ServerMetricRecorder::new();
    let local = s.local();
    let first = local.get();
    assert_eq!(*first, OrcaLoadReport::default());
    // No change: the same snapshot, no new allocation.
    assert!(Arc::ptr_eq(&first, &local.get()));

    let writer = s.clone();
    std::thread::spawn(move || writer.set_cpu_utilization(0.8))
        .join()
        .unwrap();
    assert_eq!(local.get().cpu_utilization, 0.8);
    // The old snapshot a reader still holds is unchanged.
    assert_eq!(first.cpu_utilization, 0.0);
}

/// A shielded service that takes request messages of up to 10 bytes, and
/// calls `/pkg.Svc/Get` idempotent.
struct Small;

impl Service for Small {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }

    fn request_settings(&self) -> RequestSettings {
        RequestSettings::new().max_decoding_message_size(10)
    }

    fn is_idempotent(&self, method: &str) -> bool {
        method == "/pkg.Svc/Get"
    }

    fn is_shielded(&self) -> bool {
        true
    }
}

#[test]
fn the_wrapped_services_request_settings_pass_through() {
    let wrapped = BackendMetrics::new(Small);
    assert_eq!(
        format!("{:?}", wrapped.request_settings()),
        format!("{:?}", Small.request_settings()),
    );
    assert!(format!("{:?}", wrapped.request_settings()).contains("max_decoding_message_size: 10"));
}

/// HTTP/3 0-RTT asks the wrapper whether a method is safe to repeat; it
/// answers as the wrapped service does.
#[test]
fn the_wrapped_services_idempotency_passes_through() {
    let wrapped = BackendMetrics::new(Small);
    assert!(wrapped.is_idempotent("/pkg.Svc/Get"));
    assert!(!wrapped.is_idempotent("/pkg.Svc/Put"));
}

/// A shielded service stays shielded when wrapped.
#[test]
fn the_wrapped_services_shielding_passes_through() {
    assert!(BackendMetrics::new(Small).is_shielded());
}
