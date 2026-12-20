//! Named child policies, for priority and weighted_target: each child gets
//! the endpoints under its name in the hierarchical path, and its outputs
//! come back through the parent.

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

use super::BuildContext;
use super::graceful_switch::GracefulSwitch;
use super::{
    Attributes, EndpointId, EndpointState, FixedPicker, LbConfig, LoadBalancer, LoadReport, Output,
    PickerUpdate, Rng, SubchannelState, Update, earliest, locality_label,
};
use crate::Status;

/// How long a child no longer in use is kept, so that it is still connected
/// if it comes back soon.
pub const CHILD_RETENTION: Duration = Duration::from_secs(15 * 60);

pub(super) struct Child {
    pub(super) config: Rc<dyn LbConfig>,
    policy: GracefulSwitch,
    /// Its last published state; connecting until it publishes.
    pub(super) state: PickerUpdate,
    /// Set while it is kept out of use; it is removed at this time.
    pub(super) remove_at: Option<Instant>,
    /// Drop its re-resolution requests.
    pub(super) ignore_reresolution: bool,
}

/// The children of a parent policy, by name: what priority and
/// weighted_target run their children with, and other parents can too.
///
/// Each child gets the endpoints whose hierarchical path starts with its
/// name, with the name removed, and runs behind a [`GracefulSwitch`]. A
/// child taken out of use is kept for [`CHILD_RETENTION`] (15 minutes) and then
/// removed, unless it is used again.
pub struct ChildManager {
    pub(super) map: BTreeMap<Rc<str>, Child>,
    /// The children each endpoint belongs to.
    routes: HashMap<EndpointId, Vec<Rc<str>>>,
    /// The last state of each endpoint, for children made later.
    states: HashMap<EndpointId, SubchannelState>,
    /// The endpoints of the last update, by child.
    endpoints: Result<HashMap<Rc<str>, Vec<EndpointState>>, Status>,
    /// The resolver attributes of the last update, for every child.
    attributes: Attributes,
    scratch: Output,
    ctx: BuildContext,
    rng: Rng,
    /// Children are localities, named by their names (weighted_target).
    localities: bool,
}

impl ChildManager {
    /// No children. They are built with `ctx`'s waker and seeds from it.
    pub fn new(ctx: BuildContext) -> Self {
        ChildManager {
            map: BTreeMap::new(),
            routes: HashMap::new(),
            states: HashMap::new(),
            endpoints: Ok(HashMap::new()),
            attributes: Attributes::new(),
            scratch: Output::default(),
            rng: Rng::new(ctx.seed()),
            ctx,
            localities: false,
        }
    }

    /// Builds each child as balancing within the locality of its name (see
    /// [`BuildContext::locality`]), as weighted_target does (gRFC A78).
    pub(super) fn naming_localities(mut self) -> Self {
        self.localities = true;
        self
    }

    /// Takes the resolver attributes of an update, which every child gets
    /// unchanged in its next update. Call it with each update, as
    /// [`set_endpoints`](Self::set_endpoints).
    pub fn set_attributes(&mut self, attributes: Attributes) {
        self.attributes = attributes;
    }

    /// Takes the endpoints of an update: each child gets those whose path
    /// starts with its name, with the name removed. Endpoints without a
    /// path go to no child. A resolver error goes to every child.
    pub fn set_endpoints(&mut self, endpoints: Result<Vec<EndpointState>, Status>) {
        self.routes.clear();
        let list = match endpoints {
            Ok(list) => list,
            Err(status) => {
                // Children keep the endpoints they have.
                self.endpoints = Err(status);
                return;
            }
        };
        let mut by_child: HashMap<Rc<str>, Vec<EndpointState>> = HashMap::new();
        for mut endpoint in list {
            if endpoint.path.is_empty() {
                continue;
            }
            let name = endpoint.path.remove(0);
            // One endpoint may reach several children, and one child twice
            // (at two deeper paths): each child hears of its state once.
            let names = self.routes.entry(endpoint.id).or_default();
            if !names.contains(&name) {
                names.push(name.clone());
            }
            by_child.entry(name).or_default().push(endpoint);
        }
        let routes = &self.routes;
        self.states.retain(|id, _| routes.contains_key(id));
        self.endpoints = Ok(by_child);
    }

    /// The endpoints of the last update for child `name`.
    fn endpoints_of(&self, name: &str) -> Result<Vec<EndpointState>, Status> {
        match &self.endpoints {
            Ok(by_child) => Ok(by_child.get(name).cloned().unwrap_or_default()),
            Err(status) => Err(status.clone()),
        }
    }

    /// Updates child `name` with `config` and its endpoints, making it (or
    /// a new one, when its policy changed) first. Returns whether its state
    /// changed.
    pub fn update(
        &mut self,
        name: &Rc<str>,
        config: Rc<dyn LbConfig>,
        ignore_reresolution: bool,
        now: Instant,
        out: &mut Output,
    ) -> bool {
        let endpoints = self.endpoints_of(name);
        let new = !self.map.contains_key(name);
        if new {
            let mut ctx = self.ctx.with_seed(self.rng.next_u64());
            if self.localities {
                ctx = ctx.with_locality(locality_label(name));
            }
            let mut policy = GracefulSwitch::new(ctx);
            // A new child must hear what its endpoints are doing.
            let ids: Vec<EndpointId> = endpoints.iter().flatten().map(|e| e.id).collect();
            policy.seed_states(
                ids.iter()
                    .filter_map(|id| self.states.get(id).map(|s| (*id, s.clone()))),
            );
            self.map.insert(
                name.clone(),
                Child {
                    config: config.clone(),
                    policy,
                    state: PickerUpdate {
                        state: SubchannelState::Connecting,
                        picker: Rc::new(FixedPicker::Queue),
                    },
                    remove_at: None,
                    ignore_reresolution,
                },
            );
        }
        let child = self.map.get_mut(name).expect("just made");
        child.config = config.clone();
        child.ignore_reresolution = ignore_reresolution;
        // A child that can't use the update publishes why. A change of
        // policy is graceful: the old one serves until the new one is up.
        let _ = child.policy.update(
            Update {
                endpoints,
                config,
                attributes: self.attributes.clone(),
            },
            now,
            &mut self.scratch,
        );
        self.absorb(name, out) || new
    }

    /// Moves the outputs of child `name` into `out`; returns whether it
    /// published a state.
    fn absorb(&mut self, name: &str, out: &mut Output) -> bool {
        let Some(child) = self.map.get_mut(name) else {
            return false;
        };
        match out.absorb(&mut self.scratch, child.ignore_reresolution) {
            Some(state) => {
                child.state = state;
                true
            }
            None => false,
        }
    }

    /// Passes an endpoint's state to its children; returns those whose
    /// state changed.
    pub fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) -> Vec<Rc<str>> {
        if !self.routes.contains_key(&id) {
            return Vec::new();
        }
        self.states.insert(id, state.clone());
        let names = self.routes.get(&id).cloned().unwrap_or_default();
        names
            .into_iter()
            .filter(|name| {
                let Some(child) = self.map.get_mut(name) else {
                    return false;
                };
                child
                    .policy
                    .endpoint_state(id, state, now, &mut self.scratch);
                self.absorb(name, out)
            })
            .collect()
    }

    /// Passes a load report to the endpoint's children; returns those whose
    /// state changed.
    pub fn load_report(
        &mut self,
        id: EndpointId,
        report: &LoadReport,
        now: Instant,
        out: &mut Output,
    ) -> Vec<Rc<str>> {
        let names = self.routes.get(&id).cloned().unwrap_or_default();
        names
            .into_iter()
            .filter(|name| {
                let Some(child) = self.map.get_mut(name) else {
                    return false;
                };
                child.policy.load_report(id, report, now, &mut self.scratch);
                self.absorb(name, out)
            })
            .collect()
    }

    /// Asks child `name` to exit idle; returns whether its state changed.
    pub fn exit_idle(&mut self, name: &str, now: Instant, out: &mut Output) -> bool {
        let Some(child) = self.map.get_mut(name) else {
            return false;
        };
        child.policy.exit_idle(now, &mut self.scratch);
        self.absorb(name, out)
    }

    /// Keeps child `name` out of use, and removes it after [`CHILD_RETENTION`]
    /// unless it is used again.
    pub fn deactivate(&mut self, name: &str, now: Instant) {
        if let Some(child) = self.map.get_mut(name) {
            child.remove_at.get_or_insert(now + CHILD_RETENTION);
        }
    }

    /// The state child `name` last published; connecting until it
    /// publishes. `None` for no such child.
    pub fn state(&self, name: &str) -> Option<&PickerUpdate> {
        self.map.get(name).map(|c| &c.state)
    }

    /// The children's names, in order.
    pub fn names(&self) -> impl Iterator<Item = &Rc<str>> {
        self.map.keys()
    }

    /// Whether child `name` exists and is in use.
    pub fn is_active(&self, name: &str) -> bool {
        self.map.get(name).is_some_and(|c| c.remove_at.is_none())
    }

    /// Drops child `name` now.
    pub fn remove(&mut self, name: &str) {
        self.map.remove(name);
    }

    /// Puts child `name` back in use.
    pub fn reactivate(&mut self, name: &str) {
        if let Some(child) = self.map.get_mut(name) {
            child.remove_at = None;
        }
    }

    /// Runs the children's due timers and removes children kept out of use
    /// for long enough. Returns the children whose state changed.
    pub fn timer(&mut self, now: Instant, out: &mut Output) -> Vec<Rc<str>> {
        self.map
            .retain(|_, c| c.remove_at.is_none_or(|at| at > now));
        let due: Vec<Rc<str>> = self
            .map
            .iter()
            .filter(|(_, c)| c.policy.poll_timeout().is_some_and(|at| at <= now))
            .map(|(name, _)| name.clone())
            .collect();
        due.into_iter()
            .filter(|name| {
                let child = self.map.get_mut(name).expect("listed");
                child.policy.timer(now, &mut self.scratch);
                self.absorb(name, out)
            })
            .collect()
    }

    /// When [`timer`](Self::timer) is next needed.
    pub fn poll_timeout(&self) -> Option<Instant> {
        self.map
            .values()
            .map(|c| earliest(c.remove_at, c.policy.poll_timeout()))
            .fold(None, earliest)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::super::testing::{S, config, endpoint, endpoint_at};
    use super::super::{PickArgs, PickResult};
    use super::*;
    use crate::metadata::MetadataMap;

    fn rr() -> Rc<dyn LbConfig> {
        config(r#"[{"round_robin": {}}]"#)
    }

    fn manager() -> ChildManager {
        ChildManager::new(BuildContext::detached(7))
    }

    fn name(s: &str) -> Rc<str> {
        Rc::from(s)
    }

    fn state(m: &ChildManager, child: &str) -> S {
        S::from(&m.state(child).expect("a child").state)
    }

    /// The endpoints child `child`'s picker spreads `n` picks over.
    fn picked(m: &ChildManager, child: &str, n: usize) -> BTreeSet<EndpointId> {
        let md = MetadataMap::new();
        let ext = http::Extensions::new();
        let picker = &m.state(child).expect("a child").picker;
        (0..n)
            .map(|_| match picker.pick(&PickArgs::new("/s/M", &md, &ext)) {
                PickResult::Ready(p) => p.endpoint,
                other => panic!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn children_get_the_endpoints_under_their_name() {
        let now = Instant::now();
        let mut out = Output::default();
        let mut m = manager();
        m.set_endpoints(Ok(vec![
            endpoint_at(1, &["a"]),
            endpoint_at(2, &["a", "deeper"]),
            endpoint_at(3, &["b"]),
            // No path: no child gets it.
            endpoint(4),
        ]));
        assert!(m.update(&name("a"), rr(), false, now, &mut out));
        assert!(m.update(&name("b"), rr(), false, now, &mut out));
        assert_eq!(
            m.names().map(|n| &**n).collect::<Vec<_>>(),
            ["a", "b"],
            "children are kept by name, in order"
        );
        for id in [1, 2] {
            assert_eq!(
                m.endpoint_state(id, &SubchannelState::Ready, now, &mut out),
                [name("a")]
            );
        }
        assert_eq!(state(&m, "a"), S::Ready);
        assert_eq!(state(&m, "b"), S::Connecting);
        assert_eq!(picked(&m, "a", 8), BTreeSet::from([1, 2]));
        // An endpoint no child has changes nothing.
        assert!(
            m.endpoint_state(4, &SubchannelState::Ready, now, &mut out)
                .is_empty()
        );
        assert_eq!(
            m.endpoint_state(3, &SubchannelState::Ready, now, &mut out),
            [name("b")]
        );
        assert_eq!(picked(&m, "b", 4), BTreeSet::from([3]));
    }

    /// One endpoint (one subchannel) under two children, as two xDS clusters
    /// with one backend address: both hear its state, each once, even when
    /// it is under one of them twice (#135).
    #[test]
    fn an_endpoint_under_two_children_reaches_both() {
        let now = Instant::now();
        let mut out = Output::default();
        let mut m = manager();
        m.set_endpoints(Ok(vec![
            endpoint_at(1, &["a"]),
            endpoint_at(1, &["b", "x"]),
            endpoint_at(1, &["b", "y"]),
        ]));
        m.update(&name("a"), rr(), false, now, &mut out);
        m.update(&name("b"), rr(), false, now, &mut out);
        assert_eq!(
            m.endpoint_state(1, &SubchannelState::Ready, now, &mut out),
            [name("a"), name("b")]
        );
        assert_eq!(state(&m, "a"), S::Ready);
        assert_eq!(state(&m, "b"), S::Ready);
        assert_eq!(picked(&m, "a", 2), BTreeSet::from([1]));
        assert_eq!(picked(&m, "b", 2), BTreeSet::from([1]));
    }

    #[test]
    fn a_child_made_later_hears_its_endpoints_states() {
        let now = Instant::now();
        let mut out = Output::default();
        let mut m = manager();
        m.set_endpoints(Ok(vec![endpoint_at(1, &["a"]), endpoint_at(2, &["b"])]));
        m.update(&name("a"), rr(), false, now, &mut out);
        // Endpoint 2 is ready before child b exists.
        assert!(
            m.endpoint_state(2, &SubchannelState::Ready, now, &mut out)
                .is_empty()
        );
        m.update(&name("b"), rr(), false, now, &mut out);
        assert_eq!(state(&m, "b"), S::Ready);
        assert_eq!(picked(&m, "b", 2), BTreeSet::from([2]));
    }

    #[test]
    fn a_deactivated_child_is_kept_for_the_retention_time() {
        let now = Instant::now();
        let mut out = Output::default();
        let mut m = manager();
        m.set_endpoints(Ok(vec![endpoint_at(1, &["a"]), endpoint_at(2, &["b"])]));
        m.update(&name("a"), rr(), false, now, &mut out);
        m.update(&name("b"), rr(), false, now, &mut out);
        m.endpoint_state(2, &SubchannelState::Ready, now, &mut out);

        m.deactivate("b", now);
        assert!(!m.is_active("b") && m.is_active("a"));
        assert_eq!(m.poll_timeout(), Some(now + CHILD_RETENTION));
        // Deactivating again doesn't push its removal back.
        m.deactivate("b", now + Duration::from_secs(60));
        assert_eq!(m.poll_timeout(), Some(now + CHILD_RETENTION));

        // Kept, still connected, until the retention time.
        m.timer(now + CHILD_RETENTION - Duration::from_secs(1), &mut out);
        assert_eq!(state(&m, "b"), S::Ready);

        // Used again in time: it stays, with nothing to remove.
        m.reactivate("b");
        assert!(m.is_active("b"));
        assert_eq!(m.poll_timeout(), None);
        m.timer(now + CHILD_RETENTION * 2, &mut out);
        assert_eq!(state(&m, "b"), S::Ready);
    }

    #[test]
    fn stale_children_are_dropped() {
        let now = Instant::now();
        let mut out = Output::default();
        let mut m = manager();
        m.set_endpoints(Ok(vec![endpoint_at(1, &["a"]), endpoint_at(2, &["b"])]));
        m.update(&name("a"), rr(), false, now, &mut out);
        m.update(&name("b"), rr(), false, now, &mut out);

        // Out of use for the retention time: removed.
        m.deactivate("b", now);
        m.timer(now + CHILD_RETENTION, &mut out);
        assert!(m.state("b").is_none());
        assert_eq!(m.names().map(|n| &**n).collect::<Vec<_>>(), ["a"]);
        // Its endpoint changes nothing now, and it comes back fresh.
        assert!(
            m.endpoint_state(2, &SubchannelState::Ready, now, &mut out)
                .is_empty()
        );
        assert!(m.update(&name("b"), rr(), false, now, &mut out));
        assert!(m.is_active("b"));

        // remove drops a child at once.
        m.remove("a");
        assert!(m.state("a").is_none());
        assert_eq!(m.names().map(|n| &**n).collect::<Vec<_>>(), ["b"]);
    }
}
