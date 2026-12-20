//! gRFC A78 in OpenTelemetry: `OtelMetrics` records the metrics of
//! load-balancing policies and the xDS client with their names, units and
//! labels, only those enabled, with optional labels only when asked for; and
//! `OtelObserver::client` puts the locality a pick names on the attempt metrics.
//! Runs on compio and on compio-sim.

mod common;

use std::any::Any;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use common::*;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::lb::{
    BuildContext, EndpointId, EndpointPicker, FieldErrors, LbConfig, LoadBalancer, Output,
    PickArgs, PickResult, Picked, PolicyBuilder, Registry, SubchannelState, Update,
};
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::metrics::{
    MetricsRecorder, MetricsScope, SUBCHANNEL_OPEN_CONNECTIONS, WRR_ENDPOINT_WEIGHTS,
    WRR_RR_FALLBACK, XDS_CLIENT_CONNECTED, XDS_CLIENT_RESOURCES,
};
use grpc_compio::transport::Server;
use grpc_compio::{Request, Status, rt};
use grpc_compio_otel::{OtelMetrics, OtelObserver};
use serde_json::{Map, Value};

const SUCCEEDED: &str = "grpc.lb.pick_first.connection_attempts_succeeded";
const FAILED: &str = "grpc.lb.pick_first.connection_attempts_failed";
const LOCALITY: &str = "{region=r, zone=z, sub_zone=s}";
/// The backend service the test policy names (gRFC A89).
const BACKEND: &str = "cluster-1";

#[test]
fn pick_first_metrics_reach_opentelemetry_when_enabled() {
    rt::test(|| async {
        let metrics = Metrics::new();
        // Only the successes are enabled.
        let recorder = OtelMetrics::builder()
            .enable_metrics([SUCCEEDED, FAILED])
            .disable_metrics([FAILED])
            .build(&metrics.meter());
        assert!(recorder.is_enabled(SUCCEEDED));
        assert!(!recorder.is_enabled(FAILED));
        let running = start(Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", running.addr))
            .unwrap()
            .metrics_recorder(Arc::new(recorder))
            .metrics_target("dns:///test-target")
            .connect_lazy();
        let client = Client::new(channel.clone());
        client
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(
            metrics.counter(SUCCEEDED, &[("grpc.target", "dns:///test-target")]),
            1
        );
        assert_eq!(metrics.unit(SUCCEEDED), "{attempt}");
        assert!(metrics.points(FAILED).is_empty());
        channel.close();
        running.shutdown().await;
    });
}

#[test]
fn optional_labels_are_recorded_only_when_asked_for() {
    let metrics = Metrics::new();
    let all = [
        "grpc.lb.wrr.rr_fallback",
        "grpc.lb.wrr.endpoint_weights",
        "grpc.xds_client.connected",
    ];
    let plain = OtelMetrics::builder()
        .enable_metrics(all)
        .build(&metrics.meter());
    plain.add_counter(&WRR_RR_FALLBACK, 1, &["t1"], &[LOCALITY]);
    let labelled = OtelMetrics::builder()
        .enable_metrics(all)
        .optional_labels(["grpc.lb.locality"])
        .build(&metrics.meter());
    labelled.add_counter(&WRR_RR_FALLBACK, 2, &["t2"], &[LOCALITY]);
    labelled.record_histogram(&WRR_ENDPOINT_WEIGHTS, 2.5, &["t2"], &[LOCALITY]);
    // A callback gauge (gRFC A79): its callback reports when the meter
    // collects.
    let scope = MetricsScope::new(Arc::new(labelled.clone()), "t2");
    let _connected = scope.register_callback(&[&XDS_CLIENT_CONNECTED], |reporter| {
        reporter.report(&XDS_CLIENT_CONNECTED, 1, &["xds.example.com:443"], &[]);
    });

    let points = metrics.points("grpc.lb.wrr.rr_fallback");
    let t1 = points
        .iter()
        .find(|p| p.attributes.contains(&("grpc.target".into(), "t1".into())))
        .expect("t1");
    assert_eq!(t1.attributes.len(), 1, "no locality: {t1:?}");
    assert_eq!(
        metrics.counter(
            "grpc.lb.wrr.rr_fallback",
            &[("grpc.target", "t2"), ("grpc.lb.locality", LOCALITY)]
        ),
        2
    );
    assert_eq!(
        metrics.histogram(
            "grpc.lb.wrr.endpoint_weights",
            &[("grpc.lb.locality", LOCALITY)]
        ),
        (1, 2.5)
    );
    assert_eq!(
        metrics.counter(
            "grpc.xds_client.connected",
            &[
                ("grpc.target", "t2"),
                ("grpc.xds.server", "xds.example.com:443")
            ]
        ),
        1
    );
    assert_eq!(metrics.unit("grpc.lb.wrr.endpoint_weights"), "{weight}");
    assert_eq!(metrics.unit("grpc.xds_client.connected"), "{bool}");
    // Off by default: nothing.
    let none = OtelMetrics::builder().build(&metrics.meter());
    assert!(!none.is_enabled("grpc.lb.wrr.rr_fallback"));
    let off = OtelMetrics::builder()
        .enable_metrics(all)
        .disable_all_metrics()
        .build(&metrics.meter());
    assert!(!off.is_enabled("grpc.lb.wrr.rr_fallback"));
}

/// A policy that sends every call to its first endpoint, naming its
/// locality, as xDS's cluster policy does.
struct Located;

#[derive(Debug)]
struct LocatedConfig;

impl PolicyBuilder for Located {
    fn name(&self) -> &'static str {
        "located"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(LocatedConfig))
    }
}

impl LbConfig for LocatedConfig {
    fn name(&self) -> &'static str {
        "located"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(LocatedPolicy(None))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct LocatedPolicy(Option<EndpointId>);

struct LocatedPicker(EndpointId);

impl EndpointPicker for LocatedPicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(
            Picked::new(self.0)
                .with_locality(Rc::from(LOCALITY))
                .with_label("grpc.lb.backend_service", BACKEND),
        )
    }
}

impl LoadBalancer for LocatedPolicy {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        let first = update.endpoints?.first().map(|e| e.id);
        self.0 = first;
        if let Some(id) = first {
            out.connect(id);
        }
        out.publish_fixed(SubchannelState::Connecting);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _now: Instant,
        out: &mut Output,
    ) {
        if Some(id) != self.0 {
            return;
        }
        match state {
            SubchannelState::Ready => {
                out.publish(SubchannelState::Ready, Rc::new(LocatedPicker(id)))
            }
            SubchannelState::Idle => out.connect(id),
            other => out.publish_fixed(other.clone()),
        }
    }

    fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
        if let Some(id) = self.0 {
            out.connect(id);
        }
    }
}

#[test]
fn attempts_record_the_locality_their_pick_named() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let running = start(Server::builder()).await;
        let mut registry = Registry::default();
        registry.register(Located);
        let policy = Policy::from_json_with(&registry, r#"[{"located": {}}]"#).unwrap();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://backends"),
            StaticResolver::new([running.addr]),
            policy,
        );
        let meter = metrics.meter();
        let with =
            Client::new(channel.clone().observer(
                OtelObserver::client(&meter, "with").optional_labels(["grpc.lb.locality"]),
            ));
        let without = Client::new(
            channel
                .clone()
                .observer(OtelObserver::client(&meter, "without")),
        );
        let both = Client::new(channel.clone().observer(
            OtelObserver::client(&meter, "both").optional_labels([
                "grpc.lb.backend_service",
                "no.such.label",
                "grpc.lb.locality",
            ]),
        ));
        for client in [&with, &without, &both] {
            client
                .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
        }
        let attempt = "grpc.client.attempt.duration";
        let with_target = ("grpc.target", "dns:///with");
        metrics.settle(attempt, &[with_target], 1).await;
        let located = [with_target, ("grpc.lb.locality", LOCALITY)];
        assert_eq!(metrics.histogram(attempt, &located).0, 1);
        let sent = "grpc.client.attempt.sent_total_compressed_message_size";
        assert_eq!(metrics.histogram(sent, &located).0, 1);
        // Not on the call's duration, nor where it wasn't asked for.
        let call = metrics.matching("grpc.client.call.duration", &[with_target]);
        assert!(
            call.iter()
                .all(|p| p.attributes.iter().all(|(k, _)| k != "grpc.lb.locality")),
            "{call:?}"
        );
        metrics
            .settle(attempt, &[("grpc.target", "dns:///without")], 1)
            .await;
        let plain = metrics.matching(attempt, &[("grpc.target", "dns:///without")]);
        assert!(
            plain
                .iter()
                .all(|p| p.attributes.iter().all(|(k, _)| k != "grpc.lb.locality")),
            "{plain:?}"
        );
        // Every known label asked for; unknown names add nothing, and the
        // backend service appears only where it was asked for.
        let both_target = ("grpc.target", "dns:///both");
        metrics.settle(attempt, &[both_target], 1).await;
        let labelled = metrics.matching(attempt, &[both_target]);
        assert_eq!(labelled.len(), 1, "{labelled:?}");
        let keys: Vec<&str> = labelled[0]
            .attributes
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        assert!(!keys.contains(&"no.such.label"), "{keys:?}");
        let both_labels = [
            both_target,
            ("grpc.lb.locality", LOCALITY),
            ("grpc.lb.backend_service", BACKEND),
        ];
        assert_eq!(metrics.histogram(attempt, &both_labels).0, 1);
        let with_only = metrics.matching(attempt, &[with_target]);
        assert!(
            with_only.iter().all(|p| p
                .attributes
                .iter()
                .all(|(k, _)| k != "grpc.lb.backend_service")),
            "{with_only:?}"
        );
        channel.close();
        running.shutdown().await;
    });
}

/// Metrics that aren't enabled aren't recorded, of any kind; `Debug`
/// names the enabled ones.
#[test]
fn disabled_metrics_of_every_kind_are_not_recorded() {
    let metrics = Metrics::new();
    let recorder = OtelMetrics::builder()
        .enable_metrics([SUCCEEDED])
        .build(&metrics.meter());
    recorder.add_counter(&WRR_RR_FALLBACK, 1, &["t"], &[LOCALITY]);
    recorder.record_histogram(&WRR_ENDPOINT_WEIGHTS, 1.0, &["t"], &[LOCALITY]);
    recorder.record_gauge(&XDS_CLIENT_CONNECTED, 1, &["t", "xds.example.com:443"], &[]);
    assert!(metrics.points("grpc.lb.wrr.rr_fallback").is_empty());
    assert!(metrics.points("grpc.lb.wrr.endpoint_weights").is_empty());
    assert!(metrics.points("grpc.xds_client.connected").is_empty());
    let debug = format!("{recorder:?}");
    assert!(debug.starts_with("OtelMetrics"), "{debug}");
    assert!(debug.contains(SUCCEEDED), "{debug}");
}

#[test]
fn up_down_counters_and_callback_gauges() {
    let metrics = Metrics::new();
    let recorder = OtelMetrics::builder()
        .enable_metrics([
            "grpc.subchannel.open_connections",
            "grpc.xds_client.resources",
        ])
        .optional_labels(["grpc.security_level"])
        .build(&metrics.meter());
    let open = &SUBCHANNEL_OPEN_CONNECTIONS;
    recorder.add_up_down_counter(open, 2, &["t"], &["privacy_and_integrity", "", ""]);
    recorder.add_up_down_counter(open, -1, &["t"], &["privacy_and_integrity", "", ""]);
    assert_eq!(
        metrics.counter(
            "grpc.subchannel.open_connections",
            &[
                ("grpc.target", "t"),
                ("grpc.security_level", "privacy_and_integrity")
            ]
        ),
        1
    );
    assert_eq!(
        metrics.unit("grpc.subchannel.open_connections"),
        "{connection}"
    );

    // A callback runs at each collection, until its registration drops.
    let scope = MetricsScope::new(Arc::new(recorder.clone()), "xds:///svc");
    let registration = scope.register_callback(&[&XDS_CLIENT_RESOURCES], |reporter| {
        let labels = ["#old", "acked", "envoy.config.listener.v3.Listener"];
        reporter.report(&XDS_CLIENT_RESOURCES, 3, &labels, &[]);
        // Another gauge's report isn't this gauge's.
        reporter.report(&XDS_CLIENT_CONNECTED, 1, &["s"], &[]);
    });
    let wanted = [
        ("grpc.target", "xds:///svc"),
        ("grpc.xds.cache_state", "acked"),
    ];
    assert_eq!(metrics.counter("grpc.xds_client.resources", &wanted), 3);
    assert_eq!(metrics.points("grpc.xds_client.resources").len(), 1);
    drop(registration);
    assert!(metrics.points("grpc.xds_client.resources").is_empty());
    // A callback for gauges it doesn't record isn't kept.
    let _ignored = scope.register_callback(&[&XDS_CLIENT_CONNECTED], |_| unreachable!());
    assert!(metrics.points("grpc.xds_client.connected").is_empty());
}
