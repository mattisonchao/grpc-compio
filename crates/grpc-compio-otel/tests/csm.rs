//! CSM observability end to end: two workloads exchange their metadata in
//! `x-envoy-peer-metadata` and label their metrics with both ends, on the
//! response headers and on Trailers-Only responses; channels to targets
//! that aren't CSM's neither send it nor get the labels; the xDS cluster's
//! service labels come from the pick. Runs on compio and on compio-sim.

#![cfg(feature = "csm")]

mod common;

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use common::*;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::lb::{
    BuildContext, EndpointId, EndpointPicker, FieldErrors, LbConfig, LoadBalancer, Output,
    PickArgs, PickResult, Picked, PolicyBuilder, Registry, SubchannelState, Update,
};
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::server::Server;
use grpc_compio::{Code, Request, Status, rt};
use grpc_compio_otel::csm::{CsmPlugin, CsmPluginBuilder};
use opentelemetry::KeyValue;
use serde_json::{Map, Value};

const ATTEMPT: &str = "grpc.client.attempt.duration";
const ATTEMPT_SENT: &str = "grpc.client.attempt.sent_total_compressed_message_size";
const STARTED: &str = "grpc.client.attempt.started";
const SERVER_CALL: &str = "grpc.server.call.duration";
const SERVER_RCVD: &str = "grpc.server.call.rcvd_total_compressed_message_size";
const TARGET: &str = "xds:///greeter";

/// The server: a GKE workload.
fn server_plugin() -> CsmPlugin {
    CsmPlugin::builder()
        .canonical_service("greeter")
        .workload_name("greeter-deploy")
        .mesh_id("mesh-1")
        .resource_attributes([
            KeyValue::new("cloud.platform", "gcp_kubernetes_engine"),
            KeyValue::new("cloud.account.id", "server-project"),
            KeyValue::new("cloud.availability_zone", "us-east1-b"),
            KeyValue::new("k8s.cluster.name", "cluster-1"),
            KeyValue::new("k8s.namespace.name", "ns-1"),
        ])
        .build()
}

/// The client: a GCE workload.
fn client_plugin() -> CsmPluginBuilder {
    CsmPlugin::builder()
        .canonical_service("caller")
        .workload_name("caller-mig")
        .mesh_id("mesh-1")
        .resource_attributes([
            KeyValue::new("cloud.platform", "gcp_compute_engine"),
            KeyValue::new("cloud.account.id", "client-project"),
            KeyValue::new("cloud.region", "us-west1"),
        ])
}

async fn start_server(metrics: &Metrics) -> Running {
    let csm = server_plugin();
    start(
        Server::builder()
            .observer(csm.server_observer(&metrics.meter()))
            .layer(csm.server_layer()),
    )
    .await
}

fn client_to(
    metrics: &Metrics,
    csm: &CsmPlugin,
    target: &str,
    running: &Running,
) -> Client<Channel> {
    let channel = Endpoint::from_shared(format!("http://{}", running.addr))
        .unwrap()
        .connect_lazy()
        .observer(csm.client_observer(&metrics.meter(), target))
        .layer(csm.client_layer(target));
    Client::new(channel)
}

/// The server's labels, as the client records them.
const SERVER_AS_PEER: [(&str, &str); 7] = [
    ("csm.remote_workload_type", "gcp_kubernetes_engine"),
    ("csm.remote_workload_canonical_service", "greeter"),
    ("csm.remote_workload_project_id", "server-project"),
    ("csm.remote_workload_location", "us-east1-b"),
    ("csm.remote_workload_cluster_name", "cluster-1"),
    ("csm.remote_workload_namespace_name", "ns-1"),
    ("csm.remote_workload_name", "greeter-deploy"),
];

/// The client's labels, as the server records them.
const CLIENT_AS_PEER: [(&str, &str); 5] = [
    ("csm.remote_workload_type", "gcp_compute_engine"),
    ("csm.remote_workload_canonical_service", "caller"),
    ("csm.remote_workload_project_id", "client-project"),
    ("csm.remote_workload_location", "us-west1"),
    ("csm.remote_workload_name", "caller-mig"),
];

fn keys(point: &Point) -> Vec<&str> {
    point.attributes.iter().map(|(k, _)| k.as_str()).collect()
}

#[test]
fn both_ends_label_their_metrics_with_each_other() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let running = start_server(&metrics).await;
        let csm = client_plugin().build();
        let client = client_to(&metrics, &csm, TARGET, &running);
        client
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        // A Trailers-Only response carries the server's metadata too.
        let err = client
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        let mut client_side = vec![
            ("grpc.target", TARGET),
            ("csm.workload_canonical_service", "caller"),
            ("csm.mesh_id", "mesh-1"),
            ("csm.service_name", "unknown"),
            ("csm.service_namespace_name", "unknown"),
        ];
        client_side.extend(SERVER_AS_PEER);
        let ok = [client_side.clone(), vec![("grpc.status", "OK")]].concat();
        metrics.settle(ATTEMPT, &ok, 1).await;
        assert_eq!(metrics.histogram(ATTEMPT_SENT, &ok).0, 1);
        let failed = [client_side, vec![("grpc.status", "INVALID_ARGUMENT")]].concat();
        metrics.settle(ATTEMPT, &failed, 1).await;
        // Not on the started counter.
        for point in metrics.points(STARTED) {
            assert!(
                !keys(&point).iter().any(|k| k.starts_with("csm.")),
                "{point:?}"
            );
        }

        let mut server_side = vec![
            ("csm.workload_canonical_service", "greeter"),
            ("csm.mesh_id", "mesh-1"),
        ];
        server_side.extend(CLIENT_AS_PEER);
        let ok = [server_side.clone(), vec![("grpc.status", "OK")]].concat();
        metrics.settle(SERVER_CALL, &ok, 1).await;
        assert_eq!(metrics.histogram(SERVER_RCVD, &ok).0, 1);
        for point in metrics.points(SERVER_CALL) {
            let keys = keys(&point);
            assert!(!keys.contains(&"csm.service_name"), "client only: {keys:?}");
            assert!(
                !keys.contains(&"csm.remote_workload_cluster_name"),
                "a GCE peer: {keys:?}"
            );
        }
        running.shutdown().await;
    });
}

#[test]
fn a_channel_to_another_target_sends_nothing_and_gets_no_labels() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let running = start_server(&metrics).await;
        let csm = client_plugin().build();
        let plain = client_to(&metrics, &csm, "dns:///greeter", &running);
        plain
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let target = [("grpc.target", "dns:///greeter")];
        let (count, _) = metrics.settle(ATTEMPT, &target, 1).await;
        assert_eq!(count, 1);
        for point in metrics.matching(ATTEMPT, &target) {
            assert!(
                !keys(&point).iter().any(|k| k.starts_with("csm.")),
                "{point:?}"
            );
        }
        // The server heard no metadata: its peer is unknown.
        let unknown = [
            ("csm.workload_canonical_service", "greeter"),
            ("csm.remote_workload_type", "unknown"),
            ("csm.remote_workload_canonical_service", "unknown"),
        ];
        metrics.settle(SERVER_CALL, &unknown, 1).await;
        let server = metrics.matching(SERVER_CALL, &unknown);
        assert_eq!(keys(&server[0]).len(), 6, "{server:?}");
        running.shutdown().await;
    });
}

#[test]
fn a_server_without_the_plugin_is_an_unknown_peer() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let running = start(Server::builder()).await;
        let csm = client_plugin().build();
        let client = client_to(&metrics, &csm, TARGET, &running);
        client
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let unknown = [
            ("csm.workload_canonical_service", "caller"),
            ("csm.remote_workload_type", "unknown"),
            ("csm.remote_workload_canonical_service", "unknown"),
        ];
        metrics.settle(ATTEMPT, &unknown, 1).await;
        running.shutdown().await;
    });
}

/// A policy that sends every call to its first endpoint, giving the pick
/// the CSM service labels, as xDS's cluster policy does from the cluster's
/// metadata.
struct Labelled;

#[derive(Debug)]
struct LabelledConfig;

impl PolicyBuilder for Labelled {
    fn name(&self) -> &'static str {
        "labelled"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(LabelledConfig))
    }
}

impl LbConfig for LabelledConfig {
    fn name(&self) -> &'static str {
        "labelled"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(LabelledPolicy(None))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct LabelledPolicy(Option<EndpointId>);

struct LabelledPicker(EndpointId);

impl EndpointPicker for LabelledPicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(
            Picked::new(self.0)
                .with_label("csm.service_name", "greeter-svc")
                .with_label("csm.service_namespace_name", "")
                .with_label("other.label", "ignored"),
        )
    }
}

impl LoadBalancer for LabelledPolicy {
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
                out.publish(SubchannelState::Ready, Rc::new(LabelledPicker(id)))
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
fn the_service_labels_come_from_the_pick() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let running = start_server(&metrics).await;
        let mut registry = Registry::default();
        registry.register(Labelled);
        let policy = Policy::from_json_with(&registry, r#"[{"labelled": {}}]"#).unwrap();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://greeter"),
            StaticResolver::new([running.addr]),
            policy,
        );
        let csm = client_plugin().build();
        let client = Client::new(
            channel
                .clone()
                .observer(csm.client_observer(&metrics.meter(), TARGET))
                .layer(csm.client_layer(TARGET)),
        );
        client
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let labelled = [
            ("csm.service_name", "greeter-svc"),
            // An empty label is unknown.
            ("csm.service_namespace_name", "unknown"),
            ("csm.remote_workload_canonical_service", "greeter"),
        ];
        metrics.settle(ATTEMPT, &labelled, 1).await;
        for point in metrics.points(ATTEMPT) {
            assert!(!keys(&point).contains(&"other.label"), "{point:?}");
        }
        channel.close();
        running.shutdown().await;
    });
}

#[test]
fn each_attempt_has_its_own_peer() {
    rt::test(|| async {
        let metrics = Metrics::new();
        // The first stream is refused (no metadata), the retry answered by
        // a server without the plugin.
        let addr = refuse_first().await;
        let csm = client_plugin().build();
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy()
            .observer(csm.client_observer(&metrics.meter(), TARGET))
            .layer(csm.client_layer(TARGET));
        Client::new(channel)
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        let unknown = [
            ("csm.remote_workload_type", "unknown"),
            ("csm.service_name", "unknown"),
        ];
        let refused = [unknown.to_vec(), vec![("grpc.status", "UNAVAILABLE")]].concat();
        let ok = [unknown.to_vec(), vec![("grpc.status", "OK")]].concat();
        metrics.settle(ATTEMPT, &ok, 1).await;
        assert_eq!(metrics.histogram(ATTEMPT, &refused).0, 1);
    });
}

#[test]
fn the_server_answers_only_clients_that_sent_their_metadata() {
    rt::test(|| async {
        let metrics = Metrics::new();
        let running = start_server(&metrics).await;
        let channel = Endpoint::from_shared(format!("http://{}", running.addr))
            .unwrap()
            .connect_lazy();
        let header = "x-envoy-peer-metadata";
        let echo = |request: Request<Num>| {
            let client = Client::new(channel.clone());
            async move {
                client
                    .unary(request, "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap()
            }
        };
        // No metadata, or metadata that isn't a peer's: no answer.
        let plain = echo(Request::new(num(1))).await;
        assert!(plain.metadata().get(header).is_none());
        for bad in ["", "%%%"] {
            let mut request = Request::new(num(1));
            request.metadata_mut().insert(header, bad.parse().unwrap());
            let reply = echo(request).await;
            assert!(reply.metadata().get(header).is_none(), "{bad:?}");
        }
        // A CSM client gets the server's.
        let csm = client_plugin().build();
        let reply = client_to(&metrics, &csm, TARGET, &running)
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert!(reply.metadata().get(header).is_some());
        channel.close();
        running.shutdown().await;
    });
}
