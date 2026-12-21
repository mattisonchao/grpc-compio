//! gRFC A79's process-wide registries: a metric registered by a component
//! outside grpc-compio, and a stats plugin registered for every channel
//! made afterwards; plus `MetricsScope` on its own and the labels an
//! endpoint carries (gRFC A94). A process of its own, since the
//! registries are process-wide.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use grpc_compio::client::lb::EndpointLabels;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metrics::{
    self, InstrumentKind, MetricDescriptor, MetricsError, MetricsRecorder, MetricsScope,
    SUBCHANNEL_CONNECTION_ATTEMPTS_SUCCEEDED, TARGET, WRR_ENDPOINT_WEIGHTS, XDS_CLIENT_CONNECTED,
};
use grpc_compio::server::{Listener, ListenerOptions, Routes, Server};
use grpc_compio::{Code, Request, rt};

/// Each recording's metric name and labels.
#[derive(Default)]
struct Recorded(Mutex<Vec<(String, Vec<String>)>>);

impl Recorded {
    fn push(&self, metric: &MetricDescriptor, labels: &[&str]) {
        let labels = labels.iter().map(|l| l.to_string()).collect();
        self.0
            .lock()
            .unwrap()
            .push((metric.name.to_owned(), labels));
    }

    fn named(&self, name: &str) -> Vec<Vec<String>> {
        let all = self.0.lock().unwrap();
        all.iter()
            .filter(|(n, _)| n == name)
            .map(|(_, l)| l.clone())
            .collect()
    }
}

/// A plugin that keeps the trait's defaults for which channels it takes.
impl MetricsRecorder for Recorded {
    fn add_counter(&self, metric: &MetricDescriptor, _: u64, labels: &[&str], _: &[&str]) {
        self.push(metric, labels);
    }

    fn record_histogram(&self, metric: &MetricDescriptor, _: f64, labels: &[&str], _: &[&str]) {
        self.push(metric, labels);
    }

    fn record_gauge(&self, metric: &MetricDescriptor, _: i64, labels: &[&str], _: &[&str]) {
        self.push(metric, labels);
    }
}

static QUEUED: MetricDescriptor = MetricDescriptor::new(
    "example.queue.calls",
    "EXPERIMENTAL. Calls queued by the example component.",
    "{call}",
    InstrumentKind::Counter,
    &[TARGET],
    &[],
);

#[test]
fn a_registered_metric_joins_the_registry_once() {
    metrics::register_metric(&QUEUED).unwrap();
    assert!(metrics::registry().iter().any(|d| d.name == QUEUED.name));
    assert!(matches!(
        metrics::register_metric(&QUEUED),
        Err(MetricsError::DuplicateName(name)) if name == QUEUED.name
    ));
}

async fn server() -> SocketAddr {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Server::builder().add_routes(Routes::default());
    rt::spawn(router.serve_with_listener(listener, std::future::pending())).detach();
    addr
}

#[test]
fn a_globally_registered_plugin_records_every_new_channel() {
    let recorded = Arc::new(Recorded::default());
    metrics::register_recorder(recorded.clone());
    rt::test(move || {
        let recorded = recorded.clone();
        async move {
            let addr = server().await;
            let target = format!("http://{addr}");
            let channel = Endpoint::from_shared(target).unwrap().connect_lazy();
            // The server serves nothing: the call reaches it and fails, after the
            // channel connected and counted it (gRFC A94).
            let status = Client::new(channel)
                .unary(
                    Request::new(()),
                    "/test.Svc/M",
                    ProstCodec::<(), ()>::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::Unimplemented);
            let attempts = recorded.named(SUBCHANNEL_CONNECTION_ATTEMPTS_SUCCEEDED.name);
            assert!(!attempts.is_empty(), "{attempts:?}");
            assert!(attempts[0][0].contains(&addr.to_string()), "{attempts:?}");
        }
    });
}

#[test]
fn a_scope_names_its_target_and_records_nothing_when_disabled() {
    let recorded = Arc::new(Recorded::default());
    let scope = MetricsScope::new(recorded.clone(), "dns:///a:1");
    assert_eq!(scope.target(), "dns:///a:1");
    assert!(scope.is_enabled());
    scope.record_gauge(&XDS_CLIENT_CONNECTED, 1, &["s"], &[]);
    assert_eq!(
        recorded.named(XDS_CLIENT_CONNECTED.name),
        [vec!["dns:///a:1".to_owned(), "s".to_owned()]]
    );

    let off = MetricsScope::disabled();
    assert!(!off.is_enabled());
    off.record_histogram(&WRR_ENDPOINT_WEIGHTS, 1.0, &[], &[]);
    off.record_gauge(&XDS_CLIENT_CONNECTED, 1, &[], &[]);
}

#[test]
fn endpoint_labels_list_in_the_order_first_set() {
    let labels = EndpointLabels::new()
        .with_label("grpc.lb.backend_service", "a")
        .with_label("grpc.lb.locality", "l")
        .with_label("grpc.lb.backend_service", "b");
    let all: Vec<_> = labels.labels().collect();
    assert_eq!(
        all,
        [("grpc.lb.backend_service", "b"), ("grpc.lb.locality", "l")]
    );
}
