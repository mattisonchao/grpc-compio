//! `xds_cluster_manager_experimental` (gRFC A28): a child policy per
//! cluster; each call goes to the child its route chose.

use std::any::Any;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::lb::{
    BuildContext, ChildManager, EndpointId, EndpointPicker, FieldErrors, LbConfig, LoadBalancer,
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
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let children_path = FieldErrors::field(path, "children");
        let Some(Value::Object(children)) = config.get("children") else {
            errors.add(&children_path, "must be an object");
            return None;
        };
        let mut out = BTreeMap::new();
        let mut ok = true;
        for (name, child) in children {
            let child_path = FieldErrors::field(&children_path, name);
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
                continue; // coverage: unreachable (the cluster manager removes children, never deactivates them)
            }
            let Some(s) = self.children.state(name) else {
                continue; // coverage: unreachable (every listed child has a state)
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
        self.children.set_attributes(update.attributes);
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
    use super::super::ClusterSelection;
    use super::super::testing::{Harness, S, endpoint_under};
    use grpc_compio::client::lb::{LoadReport, PickResult};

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

    /// A child that is not an object is rejected by name.
    #[test]
    fn rejects_a_child_that_is_not_an_object() {
        let e = Harness::config_errors(
            r#"[{"xds_cluster_manager_experimental": {"children": {"cluster:x": 1}}}]"#,
        );
        assert_eq!(e.len(), 1, "{e:?}");
        assert!(e[0].0.ends_with("cluster:x"), "{e:?}");
        assert_eq!(e[0].1, "must be an object");
    }

    /// A call carrying a [`ClusterSelection`] made with its public
    /// constructor goes to the child it names.
    #[test]
    fn a_public_selection_routes_the_call() {
        let sel = ClusterSelection::new("cluster:b");
        assert_eq!(sel.child(), "cluster:b");
        let mut h = Harness::new(CM);
        h.update(vec![endpoint_under(3, &["cluster:b"])]).unwrap();
        h.ready([3]);
        let mut ext = http::Extensions::new();
        ext.insert(sel);
        match h.pick_with(&ext) {
            PickResult::Ready(p) => assert_eq!(p.endpoint, 3),
            other => panic!("{other:?}"),
        }
    }

    /// With every child idle the manager is idle; exiting idle wakes the
    /// children, which connect again.
    #[test]
    fn idle_children_make_it_idle_until_it_exits_idle() {
        let mut h = Harness::new(
            r#"[{"xds_cluster_manager_experimental": {"children": {
                "cluster:b": {"childPolicy": [{"pick_first": {}}]}}}}]"#,
        );
        h.update(vec![endpoint_under(3, &["cluster:b"])]).unwrap();
        h.ready([3]);
        assert!(matches!(h.state(), S::Ready));
        h.idle([3]);
        assert!(matches!(h.state(), S::Idle), "{:?}", h.state());
        h.take_connects();
        h.exit_idle();
        assert!(matches!(h.state(), S::Connecting), "{:?}", h.state());
        assert_eq!(h.take_connects(), [3]);
    }

    /// Exiting idle when no child changes publishes nothing.
    #[test]
    fn exit_idle_without_a_change_publishes_nothing() {
        let mut h = Harness::new(
            r#"[{"xds_cluster_manager_experimental": {"children": {
                "cluster:b": {"childPolicy": [{"pick_first": {}}]}}}}]"#,
        );
        // A connected pick_first has nothing to do.
        h.update(vec![endpoint_under(3, &["cluster:b"])]).unwrap();
        h.ready([3]);
        let before = h.publishes;
        h.exit_idle();
        assert_eq!(h.publishes, before);
    }

    /// The state of an endpoint no child has publishes nothing.
    #[test]
    fn an_unknown_endpoints_state_publishes_nothing() {
        let mut h = Harness::new(CM);
        h.update(vec![endpoint_under(1, &["cluster:a"])]).unwrap();
        h.ready([1]);
        let before = h.publishes;
        h.ready([9]);
        assert_eq!(h.publishes, before);
        assert!(matches!(h.state(), S::Ready));
    }

    /// A load report goes to the endpoint's child; when the child
    /// republishes (here a session-aware one, which always does), so does
    /// the manager. A report for an endpoint no child has publishes
    /// nothing.
    #[test]
    fn load_reports_reach_the_endpoints_child() {
        let mut h = Harness::new(
            r#"[{"xds_cluster_manager_experimental": {"children": {
                "cluster:a": {"childPolicy": [{"xds_override_host_experimental": {
                    "childPolicy": [{"round_robin": {}}]}}]}}}}]"#,
        );
        h.update(vec![endpoint_under(1, &["cluster:a"])]).unwrap();
        h.ready([1]);
        let before = h.publishes;
        h.load_report(1, &LoadReport::default());
        assert_eq!(h.publishes, before + 1);
        assert_eq!(h.pick_for("cluster:a"), Some(1));
        h.load_report(9, &LoadReport::default());
        assert_eq!(h.publishes, before + 1);
    }
}
