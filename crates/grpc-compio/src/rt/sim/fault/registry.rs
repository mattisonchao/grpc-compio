//! The rules of the running simulation.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::rc::{Rc, Weak};
use std::time::Duration;

use compio_sim::buggify;

use super::rule::{Fault, FaultError, Rule, RuleId, Site};
use crate::Status;

thread_local! {
    /// The registry of the simulation running on this thread. Its sites'
    /// failpoints hold it, so it lives exactly as long as that simulation;
    /// the next simulation finds it gone and starts a new one.
    static CURRENT: RefCell<Weak<Registry>> = const { RefCell::new(Weak::new()) };
}

/// The rules injected in one simulation.
#[derive(Default)]
pub(super) struct Registry {
    next: Cell<u64>,
    rules: RefCell<Vec<Entry>>,
    /// The sites whose failpoints hold this registry.
    forced: RefCell<BTreeSet<Site>>,
}

/// An injected rule and how it has fared.
struct Entry {
    id: RuleId,
    rule: Rule,
    /// A [`chaos`] rule: a random fault the site takes, at every fire.
    chaos: bool,
    /// Matches so far, fired or not.
    seen: u64,
    fired: u64,
}

/// What a site's failpoint holds: the simulation's registry.
#[derive(Clone)]
pub(super) struct Handle(pub(super) Rc<Registry>);

fn current() -> Option<Rc<Registry>> {
    CURRENT.with_borrow(Weak::upgrade)
}

fn current_or_new() -> Rc<Registry> {
    current().unwrap_or_else(|| {
        let registry = Rc::new(Registry::default());
        CURRENT.set(Rc::downgrade(&registry));
        registry
    })
}

impl Registry {
    fn add(self: &Rc<Self>, rule: Rule, chaos: bool) -> RuleId {
        let id = RuleId(self.next.get());
        self.next.set(id.0 + 1);
        let site = rule.site;
        self.rules.borrow_mut().push(Entry {
            id,
            rule,
            chaos,
            seen: 0,
            fired: 0,
        });
        if self.forced.borrow_mut().insert(site) {
            buggify::force_value(site.name(), Handle(self.clone()));
        }
        id
    }

    /// The fault of the first rule that fires for a call to `method` (none
    /// for a connection) reaching `site` on the calling task's machine.
    pub(super) fn decide(&self, site: Site, method: Option<&str>) -> Option<Fault> {
        let machine = compio_sim::machine::current();
        let mut rules = self.rules.borrow_mut();
        for entry in rules.iter_mut() {
            let rule = &entry.rule;
            let skip = rule.site != site
                || rule.method.as_deref().is_some_and(|m| Some(m) != method)
                || rule.machine.is_some_and(|m| Some(m) != machine)
                || rule.times.is_some_and(|times| entry.fired >= times);
            if skip {
                continue;
            }
            entry.seen += 1;
            if entry.seen <= rule.after {
                continue;
            }
            if rule.probability < 1.0 && compio_sim::rand::f64() >= rule.probability {
                continue;
            }
            entry.fired += 1;
            return Some(match entry.chaos {
                true => chaos_fault(site),
                false => rule.fault.clone(),
            });
        }
        None
    }
}

/// Injects `rule` for the rest of the simulation, and returns its id. The
/// first rule that fires at a site wins, in the order they were injected.
///
/// A rule for a site the run never reaches fails the run, as a forced
/// compio-sim failpoint does; even after [`remove`] or [`clear`].
pub fn inject(rule: Rule) -> Result<RuleId, FaultError> {
    if !compio_sim::is_simulation() {
        return Err(FaultError::NotSimulated);
    }
    rule.check()?;
    Ok(current_or_new().add(rule, false))
}

/// Removes an injected rule. `false` if there was none with that id.
pub fn remove(id: RuleId) -> bool {
    current().is_some_and(|registry| {
        let mut rules = registry.rules.borrow_mut();
        let before = rules.len();
        rules.retain(|entry| entry.id != id);
        rules.len() != before
    })
}

/// Removes every injected rule.
pub fn clear() {
    if let Some(registry) = current() {
        registry.rules.borrow_mut().clear();
    }
}

/// Chaos: at every site, each call, message or connection gets a random
/// fault the site takes with probability `p`, drawn from the seed: an
/// `UNAVAILABLE` status, a delay under a second, a reset stream, a closed
/// connection or a GOAWAY. Never a stall, so calls without deadlines still
/// end. Returns the rules' ids, one per site.
pub fn chaos(p: f64) -> Result<Vec<RuleId>, FaultError> {
    if !compio_sim::is_simulation() {
        return Err(FaultError::NotSimulated);
    }
    let registry = current_or_new();
    Site::ALL
        .into_iter()
        .map(|site| {
            // The placeholder fault is never used: chaos picks one per fire.
            let rule = Rule::new(site, Fault::GoAway).probability(p);
            if !(0.0..=1.0).contains(&p) {
                return Err(FaultError::Probability(p));
            }
            Ok(registry.add(rule, true))
        })
        .collect()
}

/// A random fault `site` takes, for [`chaos`].
fn chaos_fault(site: Site) -> Fault {
    let unavailable = || Fault::Status(Status::unavailable("injected by rt::sim::fault::chaos"));
    let delay = || Fault::Delay(Duration::from_millis(compio_sim::rand::range(1..1000)));
    let cancel = || Fault::Reset(u32::from(h2::Reason::CANCEL));
    let choices: &[fn() -> Fault] = match site {
        Site::ClientCall | Site::ClientMessage => &[unavailable, delay],
        Site::ServerCall => &[unavailable, delay, cancel],
        Site::ServerMessage => &[unavailable, cancel],
        Site::ServerConnection => &[delay, cancel, || Fault::GoAway],
    };
    choices[compio_sim::rand::range(0..choices.len() as u64) as usize]()
}
