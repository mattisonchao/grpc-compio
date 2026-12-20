//! `cds_experimental`: one cluster. The xDS resolver gives it the cluster's
//! priority tree as its child policy, or the error that makes the cluster
//! unusable (it does not exist, it was rejected, it has no endpoints), which
//! then fails every call routed to it.

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::lb::{
    BuildContext, ConfigErrors, EndpointId, GracefulSwitch, LbConfig, LoadBalancer, LoadReport,
    Output, PolicyBuilder, Registry, SubchannelState, Update, config_of,
};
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
        errors: &mut ConfigErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let cluster = string_field(config, "cluster", path, errors)?;
        // Under RLS the config is a template shared by every target: the
        // trees of the clusters subscribed at call time, by name (gRFC A74).
        let source = match config.get("trees") {
            Some(Value::Object(trees)) => match trees.get(&cluster) {
                Some(Value::Object(tree)) => tree,
                Some(_) => {
                    errors.add(&ConfigErrors::field(path, "trees"), "must hold objects");
                    return None;
                }
                None => {
                    return Some(Rc::new(Config {
                        cluster,
                        child: Child::Pending,
                    }));
                }
            },
            Some(_) => {
                errors.add(&ConfigErrors::field(path, "trees"), "must be an object");
                return None;
            }
            None => config,
        };
        let child = if source.contains_key("error") {
            Child::Error(string_field(source, "error", path, errors)?)
        } else {
            Child::Tree(child_policy(source, "childPolicy", path, registry, errors)?)
        };
        Some(Rc::new(Config { cluster, child }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    cluster: String,
    child: Child,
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
        Box::new(Cds {
            ctx: ctx.clone(),
            child: GracefulSwitch::new(ctx.clone()),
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
                Update {
                    endpoints: update.endpoints,
                    config: child,
                },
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
    use grpc_compio::client::lb::PickResult;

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
}
