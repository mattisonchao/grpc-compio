//! `OtelObserver::client` puts the locality and backend service a pick
//! names on the attempt metrics, only where asked for (gRFC A78, A89).
//! Runs on compio and on compio-sim.

#[path = "../../../crates/grpc-compio-otel/tests/common/mod.rs"]
mod common;

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use common::*;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::lb::SubchannelState;
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::{BuildContext, EndpointId, EndpointPicker, LbConfig, LoadBalancer, Output, PickArgs, PickResult, Picked, PolicyBuilder, Registry, Update};
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::transport::Server;
use grpc_compio::{Request, Status, rt};
use grpc_compio_otel::OtelObserver;
use serde_json::{Map, Value};

const LOCALITY: &str = "{region=r, zone=z, sub_zone=s}";
/// The backend service the test policy names (gRFC A89).
const BACKEND: &str = "cluster-1";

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
        let metrics = Metrics::shared();
        let running = start(Server::builder()).await;
        let mut registry = Registry::default();
        registry.register(Located);
        let policy = Policy::from_json_with(&registry, r#"[{"located": {}}]"#).unwrap();
        let channel = Channel::balance_with(
            Endpoint::from_static("http://backends"),
            StaticResolver::new([running.addr]),
            policy,
        );
        let provider = metrics.provider();
        let with = Client::new(channel.clone().observer(
            OtelObserver::client(provider, "with").optional_labels(["grpc.lb.locality"]),
        ));
        let without = Client::new(
            channel
                .clone()
                .observer(OtelObserver::client(provider, "without")),
        );
        let both = Client::new(channel.clone().observer(
            OtelObserver::client(provider, "both").optional_labels([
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
