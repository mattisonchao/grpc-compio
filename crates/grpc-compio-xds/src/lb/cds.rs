//! `cds_experimental`: one cluster. The xDS resolver gives it the cluster's
//! priority tree as its child policy, or the error that makes the cluster
//! unusable (it does not exist, it was rejected, it has no endpoints), which
//! then fails every call routed to it.

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::lb::{
    BuildContext, EndpointId, FieldErrors, GracefulSwitch, LbConfig, LoadBalancer, LoadReport,
    Output, PolicyBuilder, Registry, SubchannelState, Update, config_of,
};
use grpc_compio::metrics::BACKEND_SERVICE;
use serde_json::{Map, Value};

use super::{child_policy, string_field};

pub(super) const NAME: &str = "cds_experimental";

pub(super) struct Builder;

impl PolicyBuilder for Builder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        registry: &Registry,
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let cluster = string_field(config, "cluster", path, errors)?;
        // Under RLS the config is a template shared by every target: the
        // trees of the clusters subscribed at call time, by name (gRFC A74).
        let source = match config.get("trees") {
            Some(Value::Object(trees)) => match trees.get(&cluster) {
                Some(Value::Object(tree)) => tree,
                Some(_) => {
                    errors.add(&FieldErrors::field(path, "trees"), "must hold objects");
                    return None;
                }
                None => {
                    return Some(Rc::new(Config {
                        cluster,
                        child: Child::Pending,
                        backend_service: None,
                    }));
                }
            },
            Some(_) => {
                errors.add(&FieldErrors::field(path, "trees"), "must be an object");
                return None;
            }
            None => config,
        };
        let child = if source.contains_key("error") {
            Child::Error(string_field(source, "error", path, errors)?)
        } else {
            Child::Tree(child_policy(source, "childPolicy", path, registry, errors)?)
        };
        let backend_service = source
            .get("backendService")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Some(Rc::new(Config {
            cluster,
            child,
            backend_service,
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    cluster: String,
    child: Child,
    /// The `grpc.lb.backend_service` its policies label their metrics
    /// with (gRFC A89): the cluster, unless it is an aggregate.
    backend_service: Option<String>,
}

/// What a cds policy runs.
#[derive(Debug, Clone)]
enum Child {
    /// The cluster's priority tree.
    Tree(Rc<dyn LbConfig>),
    /// Why the cluster can't be used.
    Error(String),
    /// A cluster subscribed at call time whose resources have not answered
    /// yet: calls wait.
    Pending,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        let ctx = match &self.backend_service {
            Some(name) => ctx.clone().with_label(BACKEND_SERVICE, name.as_str()),
            None => ctx.clone(),
        };
        Box::new(Cds {
            child: GracefulSwitch::new(ctx.clone()),
            ctx,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Cds {
    ctx: BuildContext,
    child: GracefulSwitch,
}

impl LoadBalancer for Cds {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        match config.child {
            Child::Tree(child) => self.child.update(
                Update::new(update.endpoints, child).with_attributes(update.attributes),
                now,
                out,
            ),
            Child::Error(e) => {
                self.child = GracefulSwitch::new(self.ctx.clone());
                out.publish_fixed(SubchannelState::TransientFailure(Status::unavailable(
                    format!("cluster {}: {e}", config.cluster),
                )));
                Ok(())
            }
            Child::Pending => {
                self.child = GracefulSwitch::new(self.ctx.clone());
                out.publish_fixed(SubchannelState::Connecting);
                Ok(())
            }
        }
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.child.endpoint_state(id, state, now, out);
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        self.child.load_report(id, report, now, out);
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        self.child.exit_idle(now, out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.child.timer(now, out);
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.child.poll_timeout()
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Harness, S, endpoint_under};
    use grpc_compio::client::lb::{LoadReport, PickResult};

    #[test]
    fn delegates_to_its_tree() {
        let mut h = Harness::new(
            r#"[{"cds_experimental": {"cluster": "c", "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        h.update(vec![endpoint_under(1, &[]), endpoint_under(2, &[])])
            .unwrap();
        h.ready([1, 2]);
        assert!(matches!(h.state(), S::Ready));
        assert!(matches!(
            h.pick_with(&http::Extensions::new()),
            PickResult::Ready(_)
        ));
    }

    #[test]
    fn fails_with_the_cluster_error() {
        let mut h =
            Harness::new(r#"[{"cds_experimental": {"cluster": "c", "error": "does not exist"}}]"#);
        h.update(vec![]).unwrap();
        match h.state() {
            S::Failure(s) => assert_eq!(s.message(), "cluster c: does not exist"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn config_errors() {
        let e = Harness::config_errors(r#"[{"cds_experimental": {"childPolicy": []}}]"#);
        assert!(e.iter().any(|(f, _)| f.ends_with("cluster")), "{e:?}");
        let e = Harness::config_errors(r#"[{"cds_experimental": {"cluster": "c"}}]"#);
        assert!(e.iter().any(|(f, _)| f.ends_with("childPolicy")), "{e:?}");
    }

    /// A cluster name that is not a string is rejected.
    #[test]
    fn rejects_a_cluster_that_is_not_a_string() {
        let e = Harness::config_errors(
            r#"[{"cds_experimental": {"cluster": 1, "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        assert_eq!(e.len(), 1, "{e:?}");
        assert!(e[0].0.ends_with("cluster"), "{e:?}");
        assert_eq!(e[0].1, "must be a string");
    }

    /// Exiting idle reaches the tree: an idle pick_first connects again.
    #[test]
    fn exit_idle_reaches_its_tree() {
        let mut h = Harness::new(
            r#"[{"cds_experimental": {"cluster": "c", "childPolicy": [{"pick_first": {}}]}}]"#,
        );
        h.update(vec![endpoint_under(1, &[])]).unwrap();
        h.ready([1]);
        h.idle([1]);
        assert!(matches!(h.state(), S::Idle), "{:?}", h.state());
        h.take_connects();
        h.exit_idle();
        assert!(matches!(h.state(), S::Connecting), "{:?}", h.state());
        assert_eq!(h.take_connects(), [1]);
    }

    /// Load reports reach the tree: a session-aware tree republishes.
    #[test]
    fn load_reports_reach_its_tree() {
        let mut h = Harness::new(
            r#"[{"cds_experimental": {"cluster": "c", "childPolicy": [
                {"xds_override_host_experimental": {"childPolicy": [{"round_robin": {}}]}}]}}]"#,
        );
        h.update(vec![endpoint_under(1, &[])]).unwrap();
        h.ready([1]);
        let before = h.publishes;
        h.load_report(1, &LoadReport::default());
        assert_eq!(h.publishes, before + 1);
        assert!(matches!(h.state(), S::Ready));
    }

    /// The tree's timers run through cds: a priority that does not
    /// connect in time fails over to the next one.
    #[test]
    fn its_trees_timers_run() {
        let mut h = Harness::new(
            r#"[{"cds_experimental": {"cluster": "c", "childPolicy": [{"priority_experimental": {
                "children": {
                    "p0": {"config": [{"round_robin": {}}]},
                    "p1": {"config": [{"round_robin": {}}]}},
                "priorities": ["p0", "p1"]}}]}}]"#,
        );
        h.update(vec![endpoint_under(1, &["p0"]), endpoint_under(2, &["p1"])])
            .unwrap();
        let at = h.poll_timeout().expect("a failover timer");
        h.timer_at(at);
        h.ready([2]);
        assert!(matches!(h.state(), S::Ready), "{:?}", h.state());
        assert!(matches!(
            h.pick_with(&http::Extensions::new()),
            PickResult::Ready(p) if p.endpoint == 2
        ));
    }
}

#[cfg(test)]
mod tree_template_tests {
    use super::super::testing::{Harness, S, endpoint_under};
    use grpc_compio::client::lb::PickResult;

    fn template(cluster: &str) -> String {
        format!(
            r#"[{{"cds_experimental": {{"cluster": "{cluster}", "trees": {{
                "ready": {{"childPolicy": [{{"round_robin": {{}}}}]}},
                "broken": {{"error": "does not exist"}}
            }}}}}}]"#
        )
    }

    #[test]
    fn a_target_runs_its_tree() {
        let mut h = Harness::new(&template("ready"));
        h.update(vec![endpoint_under(1, &[])]).unwrap();
        h.ready([1]);
        assert!(matches!(h.state(), S::Ready));
        assert!(matches!(
            h.pick_with(&http::Extensions::new()),
            PickResult::Ready(_)
        ));
    }

    #[test]
    fn a_failed_target_fails_and_an_unknown_one_waits() {
        let mut h = Harness::new(&template("broken"));
        h.update(vec![]).unwrap();
        assert!(
            matches!(h.state(), S::Failure(s) if s.message() == "cluster broken: does not exist")
        );
        let mut h = Harness::new(&template("not-yet"));
        h.update(vec![]).unwrap();
        assert!(matches!(h.state(), S::Connecting));
        assert!(matches!(
            h.pick_with(&http::Extensions::new()),
            PickResult::Queue
        ));
    }

    #[test]
    fn bad_trees() {
        let e = Harness::config_errors(r#"[{"cds_experimental": {"cluster": "c", "trees": 1}}]"#);
        assert!(e[0].0.ends_with("trees"), "{e:?}");
    }

    /// A tree template whose entry for the cluster is not an object is
    /// rejected.
    #[test]
    fn rejects_a_tree_that_is_not_an_object() {
        let e = Harness::config_errors(
            r#"[{"cds_experimental": {"cluster": "c", "trees": {"c": 1}}}]"#,
        );
        assert_eq!(e.len(), 1, "{e:?}");
        assert!(e[0].0.ends_with("trees"), "{e:?}");
        assert_eq!(e[0].1, "must hold objects");
    }
}
