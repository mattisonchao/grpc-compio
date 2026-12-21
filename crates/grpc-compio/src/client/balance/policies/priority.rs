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
            return; // coverage: unreachable (note only sees names just updated or listed by the child manager)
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
            } // coverage: unreachable (failover_at is filtered to existing children just before)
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
mod tests;
