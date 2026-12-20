//! `xds_cluster_manager_experimental` (gRFC A28): a child policy per
//! cluster; each call goes to the child its route chose.

use std::any::Any;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::lb::{
    BuildContext, ChildManager, ConfigErrors, EndpointId, EndpointPicker, LbConfig, LoadBalancer,
    LoadReport, Output, PickArgs, PickResult, PolicyBuilder, Registry, SubchannelState, Update,
    config_of,
};
use serde_json::{Map, Value};

use super::{ClusterSelection, child_policy};

pub(super) const NAME: &str = "xds_cluster_manager_experimental";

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
        let children_path = ConfigErrors::field(path, "children");
        let Some(Value::Object(children)) = config.get("children") else {
            errors.add(&children_path, "must be an object");
            return None;
        };
        let mut out = BTreeMap::new();
        let mut ok = true;
        for (name, child) in children {
            let child_path = ConfigErrors::field(&children_path, name);
            let Value::Object(child) = child else {
                errors.add(&child_path, "must be an object");
                ok = false;
                continue;
            };
            match child_policy(child, "childPolicy", &child_path, registry, errors) {
                Some(c) => {
                    out.insert(Rc::from(name.as_str()), c);
                }
                None => ok = false,
            }
        }
        ok.then(|| Rc::new(Config { children: out }) as Rc<dyn LbConfig>)
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) children: BTreeMap<Rc<str>, Rc<dyn LbConfig>>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(ClusterManager {
            children: ChildManager::new(ctx.clone()),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct ClusterManager {
    children: ChildManager,
}

impl ClusterManager {
    /// Publishes the children's pickers and the overall state: ready if
    /// any child is, else connecting, else idle, else failing.
    fn publish(&self, out: &mut Output) {
        let mut pickers = BTreeMap::new();
        let (mut ready, mut connecting, mut idle) = (false, false, false);
        for name in self.children.names() {
            if !self.children.is_active(name) {
                continue;
            }
            let Some(s) = self.children.state(name) else {
                continue;
            };
            match s.state {
                SubchannelState::Ready => ready = true,
                SubchannelState::Connecting => connecting = true,
                SubchannelState::Idle => idle = true,
                // TransientFailure, and any state added later.
                _ => {}
            }
            pickers.insert(name.clone(), s.picker.clone());
        }
        let state = if ready {
            SubchannelState::Ready
        } else if connecting {
            SubchannelState::Connecting
        } else if idle {
            SubchannelState::Idle
        } else {
            SubchannelState::TransientFailure(Status::unavailable(
                "xds_cluster_manager: no cluster is reachable",
            ))
        };
        out.publish(state, Rc::new(Picker { pickers }));
    }
}

impl LoadBalancer for ClusterManager {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        self.children.set_endpoints(update.endpoints);
        let old: Vec<Rc<str>> = self.children.names().cloned().collect();
        for name in old {
            if !config.children.contains_key(&name) {
                self.children.remove(&name);
            }
        }
        for (name, child) in &config.children {
            self.children.update(name, child.clone(), false, now, out);
        }
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        if !self.children.endpoint_state(id, state, now, out).is_empty() {
            self.publish(out);
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        if !self.children.load_report(id, report, now, out).is_empty() {
            self.publish(out);
        }
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        let names: Vec<Rc<str>> = self.children.names().cloned().collect();
        let mut changed = false;
        for name in names {
            changed |= self.children.exit_idle(&name, now, out);
        }
        if changed {
            self.publish(out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        if !self.children.timer(now, out).is_empty() {
            self.publish(out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.children.poll_timeout()
    }
}

struct Picker {
    pickers: BTreeMap<Rc<str>, Rc<dyn EndpointPicker>>,
}

impl EndpointPicker for Picker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let Some(ClusterSelection(child)) = call.extensions.get::<ClusterSelection>() else {
            return PickResult::Fail(Status::internal(
                "xds_cluster_manager: the call has no cluster selection",
            ));
        };
        match self.pickers.get(&**child) {
            Some(p) => p.pick(call),
            None => PickResult::Fail(Status::unavailable(format!(
                "xds_cluster_manager: unknown cluster {child}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{Harness, S, endpoint_under};

    const CM: &str = r#"[{"xds_cluster_manager_experimental": {"children": {
        "cluster:a": {"childPolicy": [{"round_robin": {}}]},
        "cluster:b": {"childPolicy": [{"pick_first": {}}]}
    }}}]"#;

    #[test]
    fn config_errors() {
        let e = Harness::config_errors(r#"[{"xds_cluster_manager_experimental": {}}]"#);
        assert!(e[0].0.ends_with("children"), "{e:?}");
        let e = Harness::config_errors(
            r#"[{"xds_cluster_manager_experimental": {"children": {"x": {}}}}]"#,
        );
        assert!(e[0].0.ends_with("childPolicy"), "{e:?}");
    }

    #[test]
    fn routes_each_call_to_its_cluster() {
        let mut h = Harness::new(CM);
        h.update(vec![
            endpoint_under(1, &["cluster:a"]),
            endpoint_under(2, &["cluster:a"]),
            endpoint_under(3, &["cluster:b"]),
        ])
        .unwrap();
        h.ready([1, 2, 3]);
        assert!(matches!(h.state(), S::Ready));
        let a: Vec<_> = (0..4).map(|_| h.pick_for("cluster:a")).collect();
        assert!(a.iter().all(|p| matches!(p, Some(1) | Some(2))), "{a:?}");
        assert!(a.contains(&Some(1)) && a.contains(&Some(2)));
        assert_eq!(h.pick_for("cluster:b"), Some(3));
        assert!(h.pick_fails_for("cluster:zzz").contains("unknown cluster"));
        assert!(
            h.pick_fails_without_selection()
                .contains("no cluster selection")
        );
    }

    #[test]
    fn state_is_the_best_child_state() {
        let mut h = Harness::new(CM);
        h.update(vec![
            endpoint_under(1, &["cluster:a"]),
            endpoint_under(3, &["cluster:b"]),
        ])
        .unwrap();
        h.fail([1]);
        assert!(!matches!(h.state(), S::Failure(_)));
        h.fail([3]);
        assert!(matches!(h.state(), S::Failure(_)));
        h.ready([3]);
        assert!(matches!(h.state(), S::Ready));
    }

    #[test]
    fn removed_children_go() {
        let mut h = Harness::new(CM);
        h.update(vec![
            endpoint_under(1, &["cluster:a"]),
            endpoint_under(3, &["cluster:b"]),
        ])
        .unwrap();
        h.ready([1, 3]);
        h.reconfigure(
            r#"[{"xds_cluster_manager_experimental": {"children": {
                "cluster:a": {"childPolicy": [{"round_robin": {}}]}}}}]"#,
            vec![endpoint_under(1, &["cluster:a"])],
        )
        .unwrap();
        assert_eq!(h.pick_for("cluster:a"), Some(1));
        assert!(h.pick_fails_for("cluster:b").contains("unknown cluster"));
    }
}
