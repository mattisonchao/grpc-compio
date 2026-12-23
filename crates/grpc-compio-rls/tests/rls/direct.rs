use super::*;

// --- The policy driven directly ----------------------------------------------

use std::time::Instant;

use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::Registry;
use grpc_compio::client::__internal::{
    BuildContext, EndpointId, EndpointPicker, EndpointState, LbConfig, LoadBalancer, Output,
    PickArgs, PickResult, Picked, PolicyBuilder, Update,
};
use grpc_compio::client::lb::{LoadReport, SubchannelState};
use grpc_compio_rls::RlsPolicy;
use serde_json::{Map, Value};

/// A child policy that names its target in its picks: it picks endpoint
/// `target.len()`. It refuses the target `bad`, stays silent for `quiet`,
/// fails for `failing`, and publishes again on `exit_idle`, on a load
/// report and once on a timer.
struct Probe;

#[derive(Debug)]
struct ProbeConfig(String);

struct ProbeLb {
    target: String,
    due: Option<Instant>,
}

struct ProbePicker(EndpointId);

impl EndpointPicker for ProbePicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(Picked::new(self.0))
    }
}

impl PolicyBuilder for Probe {
    fn name(&self) -> &'static str {
        "probe"
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        _registry: &Registry,
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let target = config.get("target").and_then(Value::as_str).unwrap_or("");
        if target == "bad" {
            errors.add(path, "the probe refuses target bad");
            return None;
        }
        Some(Rc::new(ProbeConfig(target.to_owned())))
    }
}

impl LbConfig for ProbeConfig {
    fn name(&self) -> &'static str {
        "probe"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(ProbeLb {
            target: self.0.clone(),
            due: None,
        })
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl ProbeLb {
    fn publish(&self, out: &mut Output) {
        match self.target.as_str() {
            "quiet" => {}
            "failing" => out.publish_fixed(SubchannelState::TransientFailure(Status::unavailable(
                "failing child",
            ))),
            target => out.publish(
                SubchannelState::Ready,
                Rc::new(ProbePicker(target.len() as EndpointId)),
            ),
        }
    }
}

impl LoadBalancer for ProbeLb {
    fn update(&mut self, _update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        self.due.get_or_insert(now);
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(&mut self, _: EndpointId, _: &SubchannelState, _: Instant, _: &mut Output) {}

    fn load_report(&mut self, _: EndpointId, _: &LoadReport, _: Instant, out: &mut Output) {
        self.publish(out);
    }

    fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
        self.publish(out);
    }

    fn timer(&mut self, _now: Instant, out: &mut Output) {
        self.due = None;
        self.publish(out);
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.due
    }
}

/// An RLS policy config over probe children.
fn probe_config(registry: &Registry, lookup: serde_json::Value) -> Rc<dyn LbConfig> {
    registry
        .parse(&json!([{"rls_experimental": {
            "routeLookupConfig": lookup,
            "childPolicy": [{"probe": {}}],
            "childPolicyConfigTargetFieldName": "target",
        }}]))
        .unwrap()
}

fn probe_registry() -> Registry {
    let mut registry = Registry::default();
    registry.register(RlsPolicy::new("service.example.com"));
    registry.register(Probe);
    registry
}

/// Picks for `user` until the policy has an answer for it, running the
/// policy's timer in between, as a channel would on its wake.
async fn pick_for(
    lb: &mut Box<dyn LoadBalancer>,
    picker: &mut Rc<dyn EndpointPicker>,
    user: &str,
) -> PickResult {
    let mut metadata = grpc_compio::metadata::MetadataMap::new();
    metadata.insert("x-user", MetadataValue::try_from(user).unwrap());
    let extensions = http::Extensions::new();
    for _ in 0..500 {
        let result = picker.pick(&PickArgs::new("/test.Svc/Who", &metadata, &extensions));
        if !matches!(result, PickResult::Queue) {
            return result;
        }
        rt::sleep(Duration::from_millis(5)).await;
        let mut out = Output::default();
        lb.timer(rt::now(), &mut out);
        if let Some(update) = out.state {
            *picker = update.picker;
        }
    }
    PickResult::Queue
}

fn picked(result: &PickResult) -> (EndpointId, Option<String>) {
    match result {
        PickResult::Ready(p) => (
            p.endpoint,
            p.metadata()
                .and_then(|m| m.get(grpc_compio_rls::RLS_DATA_HEADER))
                .map(|v| v.to_str().unwrap().to_owned()),
        ),
        other => panic!("wanted a pick, got {other:?}"),
    }
}

#[test]
fn the_policy_driven_directly() {
    rt::test(|| async {
        let world = World::start().await;
        world.rls.answer("alice", Ok(vec!["aa".into()]));
        world.rls.answer("nohdr", Ok(vec!["aa".into()]));
        world.rls.answer("badhdr", Ok(vec!["aa".into()]));
        world.rls.answer("empty", Ok(vec![]));
        world.rls.answer("refused", Ok(vec!["bad".into()]));
        world.rls.answer("silent", Ok(vec!["quiet".into()]));
        let registry = probe_registry();
        let lookup = json!({
            "grpcKeybuilders": [{
                "names": [{"service": "test.Svc"}],
                "headers": [{"key": "user", "names": ["x-user"]}],
            }],
            "lookupService": format!("http://{}", world.rls_addr),
            "lookupServiceTimeout": "2s",
            "maxAge": "60s",
            "staleAge": "0.05s",
        });
        let config = probe_config(&registry, lookup.clone());
        assert!(format!("{config:?}").starts_with("RlsConfig"));
        let mut lb = config.build(&BuildContext::detached(1));
        let mut endpoint = EndpointState::new(7, "10.0.0.7:1");
        endpoint.path = vec![Rc::from("aa")];
        let mut out = Output::default();
        let update =
            |config: &Rc<dyn LbConfig>| Update::new(Ok(vec![endpoint.clone()]), config.clone());
        lb.update(update(&config), rt::now(), &mut out).unwrap();
        let mut picker = out.state.take().unwrap().picker;

        // Header data: attached, empty, or not a header value.
        let alice = pick_for(&mut lb, &mut picker, "alice").await;
        assert_eq!(picked(&alice), (2, Some("data-for-alice".to_owned())));
        assert_eq!(
            picked(&pick_for(&mut lb, &mut picker, "nohdr").await),
            (2, None)
        );
        assert_eq!(
            picked(&pick_for(&mut lb, &mut picker, "badhdr").await),
            (2, None)
        );
        // An answer without targets is a failed lookup; a target whose
        // child config is refused; a target
        // whose child hasn't published yet.
        let PickResult::Fail(status) = pick_for(&mut lb, &mut picker, "empty").await else {
            panic!("no targets should fail");
        };
        assert!(status.message().contains("no targets"), "{status:?}");
        let PickResult::Fail(status) = pick_for(&mut lb, &mut picker, "refused").await else {
            panic!("a refused child should fail");
        };
        assert!(status.message().contains("\"bad\""), "{status:?}");
        assert!(matches!(
            pick_for(&mut lb, &mut picker, "silent").await,
            PickResult::Queue
        ));

        // A stale answer is still used, and looked up again in the
        // background, as stale.
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(picked(&pick_for(&mut lb, &mut picker, "alice").await).0, 2);
        for _ in 0..200 {
            let mut out = Output::default();
            lb.timer(rt::now(), &mut out);
            if world.rls.requests_for("alice").len() >= 2 {
                break;
            }
            rt::sleep(Duration::from_millis(5)).await;
        }
        let requests = world.rls.requests_for("alice");
        assert_eq!(requests.last().unwrap().reason, Reason::Stale as i32);

        // Children that publish again on exit_idle, a load report, and a
        // timer republish the policy.
        let mut out = Output::default();
        lb.exit_idle(rt::now(), &mut out);
        assert!(out.state.is_some());
        let mut out = Output::default();
        lb.load_report(7, &LoadReport::default(), rt::now(), &mut out);
        assert!(out.state.is_some());

        // A new route lookup config starts a new cache.
        let mut changed = lookup.clone();
        changed["cacheSizeBytes"] = json!(1024);
        let config = probe_config(&registry, changed);
        let mut out = Output::default();
        lb.update(update(&config), rt::now(), &mut out).unwrap();
        let mut picker = out.state.take().unwrap().picker;
        assert_eq!(picked(&pick_for(&mut lb, &mut picker, "alice").await).0, 2);
        world.stop.fire();
    });
}

/// A policy whose only child fails is in TRANSIENT_FAILURE; a lookup
/// service that isn't a usable target fails the lookups.
#[test]
fn the_policy_fails_with_its_children_and_its_lookup_service() {
    rt::test(|| async {
        let registry = probe_registry();
        let config = probe_config(
            &registry,
            json!({
                "grpcKeybuilders": [{"names": [{"service": "test.Svc"}],
                    "headers": [{"key": "user", "names": ["x-user"]}]}],
                "lookupService": "ftp://lookup.example.com:1",
                "defaultTarget": "failing",
            }),
        );
        let mut lb = config.build(&BuildContext::detached(1));
        let mut out = Output::default();
        lb.update(Update::new(Ok(Vec::new()), config), rt::now(), &mut out)
            .unwrap();
        let update = out.state.take().unwrap();
        assert!(update.state.is_failure(), "{:?}", update.state);
        let mut picker = update.picker;
        // The lookup fails at once; with the failing default target, so
        // does the call.
        let result = pick_for(&mut lb, &mut picker, "anyone").await;
        assert!(matches!(result, PickResult::Fail(_)), "{result:?}");
    });
}

/// Policy configs whose child policy entries aren't objects are refused;
/// `Debug` and the key builders' emptiness.
#[test]
fn odd_child_policies_and_formatting() {
    let registry = probe_registry();
    let lookup =
        json!({"grpcKeybuilders": [{"names": [{"service": "s"}]}], "lookupService": "rls:1"});
    for child_policy in [json!([1]), json!([{"probe": 1}])] {
        let bad = json!([{"rls_experimental": {
            "routeLookupConfig": lookup,
            "childPolicy": child_policy,
            "childPolicyConfigTargetFieldName": "target",
        }}]);
        assert!(registry.parse(&bad).is_err(), "{bad}");
    }
    let bad_lookup = json!([{"rls_experimental": {
        "routeLookupConfig": {"lookupService": 1},
        "childPolicy": [{"probe": {}}],
        "childPolicyConfigTargetFieldName": "target",
    }}]);
    assert!(registry.parse(&bad_lookup).is_err());

    let debug = format!("{:?}", RlsPolicy::new("h"));
    assert!(debug.contains("subscriber: false"), "{debug}");
    assert!(
        !RouteLookup::from_json(&lookup)
            .unwrap()
            .key_builders
            .is_empty()
    );
    let none = json!({"grpcKeybuilders": [], "lookupService": "rls:1"});
    assert!(
        RouteLookup::from_json(&none)
            .unwrap()
            .key_builders
            .is_empty()
    );
}

/// A policy whose children never change on `exit_idle` or a load report
/// doesn't publish again.
#[test]
fn the_policy_stays_put_when_its_children_do() {
    rt::test(|| async {
        let registry = probe_registry();
        let config = probe_config(
            &registry,
            json!({
                "grpcKeybuilders": [{"names": [{"service": "test.Svc"}]}],
                "lookupService": "rls.example.com:1",
                "defaultTarget": "quiet",
            }),
        );
        let mut lb = config.build(&BuildContext::detached(1));
        let mut out = Output::default();
        lb.update(Update::new(Ok(Vec::new()), config), rt::now(), &mut out)
            .unwrap();
        let mut out = Output::default();
        lb.exit_idle(rt::now(), &mut out);
        assert!(out.state.is_none());
        lb.load_report(99, &LoadReport::default(), rt::now(), &mut out);
        assert!(out.state.is_none());
    });
}
