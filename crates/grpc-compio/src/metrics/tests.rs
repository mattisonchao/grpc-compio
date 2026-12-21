use super::*;

#[test]
fn names_are_unique_and_experimental_metrics_are_off() {
    let mut names: Vec<&str> = registry().iter().map(|d| d.name).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), registry().len(), "duplicate metric names");
    for d in registry() {
        assert!(!d.enabled_by_default, "{} is experimental", d.name);
        // Server and TCP metrics have no target.
        if !d.name.starts_with("grpc.server.") && !d.name.starts_with("grpc.tcp.") {
            assert_eq!(d.labels[0], TARGET, "{} starts with the target", d.name);
        }
        assert!(d.description.starts_with("EXPERIMENTAL"));
    }
}

#[test]
fn a_scope_puts_the_target_first() {
    let recorder = Arc::new(TestRecorder::default());
    let scope = MetricsScope::new(recorder.clone(), "dns:///a:1");
    scope.add_counter(&XDS_CLIENT_SERVER_FAILURE, 2, &["xds:///s"], &[]);
    scope.record_histogram(
        &WRR_ENDPOINT_WEIGHTS,
        1.5,
        &[],
        &["{region=r, zone=z, sub_zone=s}"],
    );
    scope.record_gauge(&XDS_CLIENT_CONNECTED, 1, &["xds:///s"], &[]);
    let records = recorder.take();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].name, "grpc.xds_client.server_failure");
    assert_eq!(records[0].labels, ["dns:///a:1", "xds:///s"]);
    assert_eq!(records[0].value, 2.0);
    assert_eq!(records[1].labels, ["dns:///a:1"]);
    assert_eq!(
        records[1].optional_labels,
        ["{region=r, zone=z, sub_zone=s}"]
    );
    assert_eq!(records[2].value, 1.0);
    // Nothing without a recorder.
    let off = MetricsScope::disabled();
    assert!(!off.is_enabled());
    off.add_counter(&WRR_RR_FALLBACK, 1, &[], &[""]);
}

static GAUGE: MetricDescriptor = MetricDescriptor::new(
    "test.gauge",
    "EXPERIMENTAL. A test gauge.",
    "{thing}",
    InstrumentKind::CallbackGauge,
    &[TARGET, "test.kind"],
    &["test.extra"],
);

#[test]
fn up_down_counters_and_callbacks_go_through_the_scope() {
    let recorder = Arc::new(TestRecorder::default());
    let scope = MetricsScope::new(recorder.clone(), "dns:///a:1");
    scope.add_up_down_counter(&SUBCHANNEL_OPEN_CONNECTIONS, -1, &[], &["none", "", ""]);
    let [r] = &recorder.take()[..] else { panic!() };
    assert_eq!(
        (r.name, r.value),
        ("grpc.subchannel.open_connections", -1.0)
    );
    assert_eq!(r.labels, ["dns:///a:1"]);

    let registration = scope.register_callback(&[&GAUGE], |reporter| {
        reporter.report(&GAUGE, 7, &["k"], &["x"]);
    });
    assert_eq!(recorder.callbacks(), 1);
    recorder.collect();
    recorder.collect();
    let records = recorder.take();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].name, "test.gauge");
    assert_eq!(records[0].value, 7.0);
    assert_eq!(records[0].labels, ["dns:///a:1", "k"]);
    assert_eq!(records[0].optional_labels, ["x"]);
    assert!(format!("{registration:?}").contains("CallbackRegistration"));
    drop(registration);
    assert_eq!(recorder.callbacks(), 0);
    recorder.collect();
    assert!(recorder.take().is_empty());

    // Without a recorder: nothing to register with.
    let off = MetricsScope::disabled();
    off.add_up_down_counter(&SUBCHANNEL_OPEN_CONNECTIONS, 1, &[], &[]);
    drop(off.register_callback(&[&GAUGE], |_| unreachable!()));
}

#[test]
fn a_callback_knows_its_gauges() {
    let recorder = Arc::new(TestRecorder::default());
    let scope = MetricsScope::new(recorder.clone(), "t");
    let _registration = scope.register_callback(&[&GAUGE], |_| {});
    let callback = recorder.callbacks.lock().unwrap()[0].1.clone();
    assert_eq!(callback.metrics().len(), 1);
    assert_eq!(callback.metrics()[0].name, "test.gauge");
    assert!(format!("{callback:?}").contains("test.gauge"));
}

#[cfg(feature = "client")]
struct Picky(TestRecorder);

#[cfg(feature = "client")]
impl MetricsRecorder for Picky {
    fn add_counter(&self, m: &MetricDescriptor, v: u64, l: &[&str], o: &[&str]) {
        self.0.add_counter(m, v, l, o);
    }
    fn record_histogram(&self, m: &MetricDescriptor, v: f64, l: &[&str], o: &[&str]) {
        self.0.record_histogram(m, v, l, o);
    }
    fn record_gauge(&self, m: &MetricDescriptor, v: i64, l: &[&str], o: &[&str]) {
        self.0.record_gauge(m, v, l, o);
    }
    fn is_enabled_for_channel(&self, target: &str, authority: &str) -> bool {
        target == "dns:///picky:1" && authority == "picky:1"
    }
}

#[cfg(feature = "client")]
#[test]
fn global_recorders_join_the_channels_they_accept() {
    let picky = Arc::new(Picky(TestRecorder::default()));
    register_recorder(picky.clone());
    // Default trait methods: no up/down counters or callbacks, every
    // server.
    assert!(picky.is_enabled_for_server());
    picky.add_up_down_counter(&SUBCHANNEL_OPEN_CONNECTIONS, 1, &[], &[]);
    picky.register_callback(
        CallbackId::next(),
        Arc::new(MetricsCallback {
            metrics: Vec::new(),
            f: Box::new(|_| {}),
        }),
    );
    picky.unregister_callback(CallbackId::next());

    let own = Arc::new(TestRecorder::default());
    let scope = MetricsScope::for_channel(Some(own.clone()), "dns:///picky:1", "picky:1");
    assert!(format!("{scope:?}").contains("recorders"));
    scope.add_counter(&WRR_RR_FALLBACK, 1, &[], &["", ""]);
    scope.record_histogram(&WRR_ENDPOINT_WEIGHTS, 1.0, &[], &["", ""]);
    scope.record_gauge(&XDS_CLIENT_CONNECTED, 1, &["s"], &[]);
    assert_eq!(own.take().len(), 3);
    assert_eq!(picky.0.take().len(), 3);
    // Another channel: only its own recorder, or none.
    let other = MetricsScope::for_channel(None, "dns:///other:1", "other:1");
    assert!(!other.is_enabled());
    other.add_counter(&WRR_RR_FALLBACK, 1, &[], &["", ""]);
    assert!(picky.0.take().is_empty());
}

#[test]
fn descriptors_from_other_crates() {
    let d = MetricDescriptor::new("x", "d", "u", InstrumentKind::Counter, &[], &[]);
    assert!(!d.enabled_by_default);
    assert!(d.enabled_by_default(true).enabled_by_default);
    static DUP: MetricDescriptor = MetricDescriptor::new(
        "grpc.lb.wrr.rr_fallback",
        "",
        "",
        InstrumentKind::Counter,
        &[],
        &[],
    );
    let err = register_metric(&DUP).unwrap_err();
    assert_eq!(
        err.to_string(),
        "a metric named grpc.lb.wrr.rr_fallback is registered already"
    );
}

/// A disabled scope drops histograms and gauges too, and has an empty target.
#[test]
fn a_disabled_scope_records_nothing() {
    let off = MetricsScope::disabled();
    off.record_histogram(&WRR_ENDPOINT_WEIGHTS, 1.0, &[], &[""]);
    off.record_gauge(&XDS_CLIENT_CONNECTED, 1, &[""], &[]);
    assert_eq!(off.target(), "");
    assert_eq!(
        format!("{off:?}"),
        "MetricsScope { recorders: 0, target: \"\" }"
    );
}

/// A scope with a recorder names its target.
#[test]
fn a_scope_names_its_target() {
    let scope = MetricsScope::new(Arc::new(TestRecorder::default()), "dns:///a:1");
    assert_eq!(scope.target(), "dns:///a:1");
    assert!(format!("{scope:?}").contains("recorders: 1"));
}

/// An experimental descriptor is off by default and keeps what it was given.
#[test]
fn experimental_descriptors_are_off() {
    let d = experimental(
        "x.y",
        "EXPERIMENTAL. z",
        "{z}",
        InstrumentKind::Gauge,
        &["a"],
        &[],
    );
    assert_eq!(
        (d.name, d.unit, d.kind),
        ("x.y", "{z}", InstrumentKind::Gauge)
    );
    assert!(!d.enabled_by_default);
}
