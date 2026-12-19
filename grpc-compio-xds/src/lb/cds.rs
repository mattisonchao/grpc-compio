//! `cds_experimental`: one cluster. The xDS resolver gives it the cluster's
//! priority tree as its child policy, or the error that makes the cluster
//! unusable (it does not exist, it was rejected, it has no endpoints), which
//! then fails every call routed to it.

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::lb::{
    ConfigErrors, Connectivity, EndpointId, GracefulSwitch, LbConfig, LoadBalancer, LoadReport,
    Output, PolicyBuilder, Registry, Update, config_of,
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
        let child = if config.contains_key("error") {
            Err(string_field(config, "error", path, errors)?)
        } else {
            Ok(child_policy(config, "childPolicy", path, registry, errors)?)
        };
        Some(Rc::new(Config { cluster, child }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    cluster: String,
    child: Result<Rc<dyn LbConfig>, String>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, seed: u64) -> Box<dyn LoadBalancer> {
        Box::new(Cds {
            child: GracefulSwitch::new(seed),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Cds {
    child: GracefulSwitch,
}

impl LoadBalancer for Cds {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        match config.child {
            Ok(child) => self.child.update(
                Update {
                    endpoints: update.endpoints,
                    config: child,
                },
                now,
                out,
            ),
            Err(e) => {
                self.child = GracefulSwitch::new(0);
                out.publish_fixed(Connectivity::TransientFailure(Status::unavailable(
                    format!("cluster {}: {e}", config.cluster),
                )));
                Ok(())
            }
        }
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &Connectivity,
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
