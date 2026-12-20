//! priority (gRFC A56): child policies in priority order; calls go to the
//! highest priority child that works.
//!
//! Children are made lazily, from the top: a child is tried when every
//! child above it is failing. A new child, or one that was ready or idle and
//! went back to connecting, gets [`FAILOVER_TIMEOUT`] to become ready or
//! idle before the next priority is tried too. A child that is ready or idle
//! is used, and every child below it is deactivated: kept for
//! [`CHILD_RETENTION`](super::children::CHILD_RETENTION) and removed unless it is used
//! again. When every child fails, the lowest priority's failure is
//! published.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use super::BuildContext;
use super::children::ChildManager;
use super::registry::optional;
use super::{
    EndpointId, FixedPicker, LbConfig, LoadBalancer, LoadReport, Output, PickerUpdate,
    PolicyBuilder, Registry, SubchannelState, Update, config_of, earliest, publish_fixed,
};
use crate::Status;
use crate::client::service_config::json::{self, Errors};

pub(super) const NAME: &str = "priority_experimental";

/// How long a connecting child has before the next priority is tried.
pub(super) const FAILOVER_TIMEOUT: Duration = Duration::from_secs(10);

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
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        let mut ok = true;
        let mut children = BTreeMap::new();
        let children_path = json::field(path, "children");
        if let Some(value) = json::required(config, "children", path, errors)
            && let Some(object) = json::object(value, &children_path, errors)
        {
            for (name, child) in object {
                let child_path = json::field(&children_path, name);
                let Some(child) = json::object(child, &child_path, errors) else {
                    ok = false;
                    continue;
                };
                let ignore = optional(
                    child,
                    "ignore_reresolution_requests",
                    &child_path,
                    errors,
                    json::boolean,
                );
                let parsed =
                    json::required(child, "config", &child_path, errors).and_then(|list| {
                        registry.parse_list(list, &json::field(&child_path, "config"), errors)
                    });
                match parsed {
                    Some(config) => {
                        children.insert(
                            Rc::from(name.as_str()),
                            ChildConfig {
                                config,
                                ignore_reresolution_requests: ignore.unwrap_or(false),
                            },
                        );
                    }
                    None => ok = false,
                }
            }
        } else {
            ok = false;
        }
        let mut priorities: Vec<Rc<str>> = Vec::new();
        let priorities_path = json::field(path, "priorities");
        if let Some(value) = json::required(config, "priorities", path, errors)
            && let Some(list) = json::array(value, &priorities_path, errors)
        {
            for (i, name) in list.iter().enumerate() {
                let name_path = format!("{priorities_path}[{i}]");
                let Some(name) = json::string(name, &name_path, errors) else {
                    ok = false;
                    continue;
                };
                if priorities.iter().any(|p| &**p == name) {
                    errors.add(&name_path, format!("priority {name:?} is listed twice"));
                    ok = false;
                } else if ok && !children.contains_key(name) {
                    errors.add(&name_path, format!("no child named {name:?}"));
                    ok = false;
                }
                priorities.push(Rc::from(name));
            }
        } else {
            ok = false;
        }
        ok.then(|| {
            Rc::new(Config {
                children,
                priorities,
            }) as Rc<dyn LbConfig>
        })
    }
}

#[derive(Debug, Clone)]
pub(super) struct ChildConfig {
    pub(super) config: Rc<dyn LbConfig>,
    pub(super) ignore_reresolution_requests: bool,
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) children: BTreeMap<Rc<str>, ChildConfig>,
    /// Child names, highest priority first; each is in `children`.
    pub(super) priorities: Vec<Rc<str>>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(Priority {
            config: self.clone(),
            children: ChildManager::new(ctx.clone()),
            failover_at: HashMap::new(),
            was_up: HashSet::new(),
            current: None,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Priority {
    config: Config,
    children: ChildManager,
    /// Children given time to connect, and until when.
    failover_at: HashMap<Rc<str>, Instant>,
    /// Children whose last state was ready or idle.
    was_up: HashSet<Rc<str>>,
    /// The index in `priorities` of the child in use.
    current: Option<usize>,
}

impl Priority {
    /// Records child `name`'s new state: ready, idle and failure end its
    /// failover time; going from ready or idle to connecting starts it.
    fn note(&mut self, name: &Rc<str>, now: Instant) {
        let Some(child) = self.children.map.get(name) else {
            return;
        };
        match child.state.state {
            SubchannelState::Ready | SubchannelState::Idle => {
                self.failover_at.remove(name);
                self.was_up.insert(name.clone());
            }
            SubchannelState::TransientFailure(_) => {
                self.failover_at.remove(name);
                self.was_up.remove(name);
            }
            SubchannelState::Connecting => {
                if self.was_up.remove(name) && child.remove_at.is_none() {
                    self.failover_at
                        .insert(name.clone(), now + FAILOVER_TIMEOUT);
                }
            }
        }
    }

    fn changed(&mut self, names: Vec<Rc<str>>, now: Instant, out: &mut Output) {
        if names.is_empty() {
            return;
        }
        for name in &names {
            self.note(name, now);
        }
        self.choose(now, out);
    }

    /// Picks the child to use, from the top, making children as needed.
    fn choose(&mut self, now: Instant, out: &mut Output) {
        let priorities = self.config.priorities.clone();
        for (i, name) in priorities.iter().enumerate() {
            if !self.children.map.contains_key(name) {
                let child = self.config.children[name].clone();
                self.failover_at
                    .insert(name.clone(), now + FAILOVER_TIMEOUT);
                self.children.update(
                    name,
                    child.config,
                    child.ignore_reresolution_requests,
                    now,
                    out,
                );
                self.note(name, now);
            }
            self.children.reactivate(name);
            let state = &self.children.map[name].state.state;
            let usable = match state {
                SubchannelState::Ready | SubchannelState::Idle => true,
                SubchannelState::Connecting => self.failover_at.contains_key(name),
                SubchannelState::TransientFailure(_) => false,
            };
            if usable {
                return self.select(i, now, out);
            }
        }
        // Every child is failing: the lowest priority's failure shows.
        self.select(priorities.len() - 1, now, out);
    }

    fn select(&mut self, index: usize, now: Instant, out: &mut Output) {
        self.current = Some(index);
        for name in &self.config.priorities[index + 1..] {
            self.children.deactivate(name, now);
            self.failover_at.remove(name);
        }
        let child = &self.children.map[&self.config.priorities[index]];
        out.publish(child.state.state.clone(), child.state.picker.clone());
    }

    fn current_name(&self) -> Option<Rc<str>> {
        self.current.map(|i| self.config.priorities[i].clone())
    }
}

impl LoadBalancer for Priority {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        self.config = config_of(&*update.config, NAME)?;
        if self.config.priorities.is_empty() {
            let status = Status::unavailable("priority policy has no priorities");
            publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
            return Err(status);
        }
        self.children.set_attributes(update.attributes);
        self.children.set_endpoints(update.endpoints);
        if self
            .current
            .is_some_and(|i| i >= self.config.priorities.len())
        {
            self.current = None;
        }
        let names: Vec<Rc<str>> = self.children.map.keys().cloned().collect();
        let mut changed = Vec::new();
        for name in names {
            let in_use = self.config.priorities.contains(&name);
            match self.config.children.get(&name).filter(|_| in_use) {
                Some(child) => {
                    let child = child.clone();
                    if self.children.update(
                        &name,
                        child.config,
                        child.ignore_reresolution_requests,
                        now,
                        out,
                    ) {
                        changed.push(name);
                    }
                }
                None => {
                    self.children.deactivate(&name, now);
                    self.failover_at.remove(&name);
                }
            }
        }
        for name in &changed {
            self.note(name, now);
        }
        self.choose(now, out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        let changed = self.children.endpoint_state(id, state, now, out);
        self.changed(changed, now, out);
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        let changed = self.children.load_report(id, report, now, out);
        self.changed(changed, now, out);
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        if let Some(name) = self.current_name()
            && self.children.exit_idle(&name, now, out)
        {
            self.changed(vec![name], now, out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        let changed = self.children.timer(now, out);
        let map = &self.children.map;
        self.failover_at.retain(|name, _| map.contains_key(name));
        self.was_up.retain(|name| map.contains_key(name));
        let expired: Vec<Rc<str>> = self
            .failover_at
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(name, _)| name.clone())
            .collect();
        for name in &expired {
            // Still connecting: treat it as failing, and try the next.
            self.failover_at.remove(name);
            if let Some(child) = self.children.map.get_mut(name) {
                let status = Status::unavailable("priority child did not connect in time");
                child.state = PickerUpdate {
                    state: SubchannelState::TransientFailure(status.clone()),
                    picker: Rc::new(FixedPicker::Fail(status)),
                };
            }
        }
        for name in &changed {
            self.note(name, now);
        }
        if !changed.is_empty() || !expired.is_empty() {
            self.choose(now, out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        let failover = self.failover_at.values().copied().min();
        earliest(failover, self.children.poll_timeout())
    }
}

#[cfg(test)]
mod tests {
    use super::super::children::CHILD_RETENTION;
    use super::super::testing::{Harness, S, config_errors, endpoint_at, failure, kind};
    use super::*;

    /// Children `p0`, `p1`, `p2` of round_robin, in that order.
    const THREE: &str = r#"[{"priority_experimental": {
        "children": {
            "p0": {"config": [{"round_robin": {}}]},
            "p1": {"config": [{"round_robin": {}}]},
            "p2": {"config": [{"round_robin": {}}], "ignore_reresolution_requests": true}
        },
        "priorities": ["p0", "p1", "p2"]}}]"#;

    /// Endpoint 1 in p0, 2 in p1, 3 in p2.
    fn three() -> Vec<super::super::EndpointState> {
        vec![
            endpoint_at(1, &["p0"]),
            endpoint_at(2, &["p1"]),
            endpoint_at(3, &["p2"]),
        ]
    }

    #[test]
    fn config_errors_name_fields() {
        let e = config_errors(r#"[{"priority_experimental": {}}]"#);
        assert_eq!(e.len(), 2);
        let e = config_errors(
            r#"[{"priority_experimental": {"children": {"a": {"config": [{"round_robin": {}}]}},
                "priorities": ["a", "b", "a"]}}]"#,
        );
        assert_eq!(
            e,
            [
                (
                    "loadBalancingConfig[0].priority_experimental.priorities[1]".to_owned(),
                    "no child named \"b\"".to_owned()
                ),
                (
                    "loadBalancingConfig[0].priority_experimental.priorities[2]".to_owned(),
                    "priority \"a\" is listed twice".to_owned()
                ),
            ]
        );
        let e = config_errors(
            r#"[{"priority_experimental": {"children": {"a": {}}, "priorities": ["a"]}}]"#,
        );
        assert_eq!(
            e[0].0,
            "loadBalancingConfig[0].priority_experimental.children.a.config"
        );
    }

    #[test]
    fn uses_the_first_child_and_makes_others_lazily() {
        let mut h = Harness::new(THREE);
        h.update(three()).unwrap();
        // Only p0 is made, and connects endpoint 1.
        assert_eq!(h.connects(), [1]);
        assert_eq!(h.state(), S::Connecting);
        h.set(1, SubchannelState::Ready);
        assert_eq!(h.state(), S::Ready);
        assert_eq!(h.picked(), 1);
    }

    #[test]
    fn failing_child_fails_over_to_the_next() {
        let mut h = Harness::new(THREE);
        h.update(three()).unwrap();
        h.connects();
        h.set(1, SubchannelState::Connecting);
        h.set(1, failure("p0 down"));
        // p1 is made and tried.
        assert_eq!(h.connects(), [2]);
        assert_eq!(h.state(), S::Connecting);
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.picked(), 2);
        // p0 comes back: it takes over again.
        h.set(1, SubchannelState::Ready);
        assert_eq!(h.picked(), 1);
    }

    #[test]
    fn connecting_child_gets_the_failover_timeout() {
        let mut h = Harness::new(THREE);
        h.update(three()).unwrap();
        h.connects();
        h.set(1, SubchannelState::Connecting);
        assert_eq!(h.state(), S::Connecting);
        assert_eq!(h.lb.poll_timeout(), Some(h.start + FAILOVER_TIMEOUT));
        h.advance(Duration::from_secs(9));
        assert!(h.connects().is_empty());
        h.advance(Duration::from_secs(1));
        // p0 timed out: p1 is tried.
        assert_eq!(h.connects(), [2]);
        h.set(2, SubchannelState::Connecting);
        h.advance(FAILOVER_TIMEOUT);
        assert_eq!(h.connects(), [3]);
        h.set(3, failure("p2 down"));
        // Everything failing: the last priority's failure shows.
        assert_eq!(h.state(), S::Failure("p2 down".into()));
        // p1 connects: it is used.
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.picked(), 2);
    }

    #[test]
    fn ready_child_that_reconnects_restarts_the_timer() {
        let mut h = Harness::new(THREE);
        h.update(three()).unwrap();
        h.set(1, SubchannelState::Ready);
        h.advance(Duration::from_secs(60));
        assert_eq!(h.lb.poll_timeout(), None);
        // Losing its only endpoint makes the round_robin child idle, then
        // connecting.
        h.set(1, SubchannelState::Idle);
        h.set(1, SubchannelState::Connecting);
        assert_eq!(h.state(), S::Connecting);
        assert_eq!(h.lb.poll_timeout(), Some(h.now + FAILOVER_TIMEOUT));
        h.connects();
        h.advance(FAILOVER_TIMEOUT);
        assert_eq!(h.connects(), [2]);
    }

    #[test]
    fn lower_children_are_kept_then_removed() {
        let mut h = Harness::new(THREE);
        h.update(three()).unwrap();
        h.set(1, failure("p0 down"));
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.picked(), 2);
        // p0 is back: p1 is deactivated, kept for the retention time.
        h.set(1, SubchannelState::Ready);
        h.advance(CHILD_RETENTION - Duration::from_secs(1));
        h.set(1, failure("p0 down again"));
        // p1 still exists, ready: used at once.
        assert_eq!(h.picked(), 2);
        h.set(1, SubchannelState::Ready);
        h.connects();
        h.advance(CHILD_RETENTION);
        // p1 was removed: when p0 fails, a new p1 starts from idle.
        h.set(1, failure("p0 down"));
        assert_eq!(h.state(), S::Ready, "endpoint 2 is still ready");
        assert_eq!(h.picked(), 2);
    }

    #[test]
    fn reresolution_requests_can_be_ignored() {
        let mut h = Harness::new(THREE);
        h.update(three()).unwrap();
        h.set(1, failure("p0 down"));
        assert_eq!(h.resolutions(), 1);
        h.set(2, failure("p1 down"));
        assert_eq!(h.resolutions(), 1);
        // p2 ignores them.
        h.set(3, failure("p2 down"));
        assert_eq!(h.resolutions(), 0);
    }

    #[test]
    fn removed_priority_is_deactivated_and_config_changes_reach_children() {
        let mut h = Harness::new(THREE);
        h.update(three()).unwrap();
        h.set(1, SubchannelState::Ready);
        let two = r#"[{"priority_experimental": {
            "children": {
                "p0": {"config": [{"pick_first": {}}]},
                "p1": {"config": [{"round_robin": {}}]}
            },
            "priorities": ["p1", "p0"]}}]"#;
        h.reconfigure(two, vec![endpoint_at(1, &["p0"]), endpoint_at(2, &["p1"])])
            .unwrap();
        // p1 is now first: it is made and connects.
        assert!(h.connects().contains(&2));
        assert_eq!(h.state(), S::Connecting);
        h.set(2, SubchannelState::Ready);
        assert_eq!(h.picked(), 2);
        // p0 became a pick_first child that knows endpoint 1 is ready.
        h.set(2, failure("p1 down"));
        assert_eq!(h.picked(), 1);
    }

    #[test]
    fn exit_idle_reaches_the_current_child() {
        let mut h = Harness::new(
            r#"[{"priority_experimental": {
            "children": {"p0": {"config": [{"ring_hash_experimental": {}}]}},
            "priorities": ["p0"]}}]"#,
        );
        h.update(vec![endpoint_at(1, &["p0"])]).unwrap();
        assert_eq!(h.state(), S::Idle);
        assert!(h.connects().is_empty());
        h.exit_idle();
        assert_eq!(h.connects(), [1]);
        // ring_hash counts it as connecting now: picks wait.
        assert_eq!(kind(&h.pick()), "queue");
    }

    #[test]
    fn empty_priorities_fail() {
        let mut h =
            Harness::new(r#"[{"priority_experimental": {"children": {}, "priorities": []}}]"#);
        assert!(h.update(vec![]).is_err());
        assert!(matches!(h.state(), S::Failure(_)));
    }
}
