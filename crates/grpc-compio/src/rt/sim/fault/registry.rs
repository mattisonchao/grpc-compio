//! The rules of the running simulation.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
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
    /// How often each armed site was reached, and how often a rule fired
    /// there.
    counts: RefCell<BTreeMap<Site, (u64, u64)>>,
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
        let fault = self.pick(site, method);
        let mut counts = self.counts.borrow_mut();
        let (reached, fired) = counts.entry(site).or_default();
        *reached += 1;
        *fired += u64::from(fault.is_some());
        fault
    }

    fn pick(&self, site: Site, method: Option<&str>) -> Option<Fault> {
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

/// Chaos at the RPC-level sites ([`Site::RPC`]): each call, message or
/// connection gets a random fault the site takes with probability `p`,
/// drawn from the seed: an `UNAVAILABLE` status, a delay under a second, a
/// reset stream, a closed connection or a GOAWAY. Never a stall, so calls
/// without deadlines still end. Returns the rules' ids, one per site.
pub fn chaos(p: f64) -> Result<Vec<RuleId>, FaultError> {
    chaos_on(Site::RPC, p)
}

/// Chaos at the given sites: each time one is reached, it takes a random
/// fault with probability `p`, drawn from the seed. The faults are the ones
/// a healthy system recovers from: an `UNAVAILABLE` status, a delay under a
/// second, a reset stream or connection, a GOAWAY, a refused dial or accept,
/// a reset socket, one-byte reads and writes, late timers, a NACKed xDS
/// update. Never a stall. Returns the rules' ids, one per site.
///
/// As with any rule, a site the run never reaches fails it, so pass only
/// the sites the workload goes through (`Site::ALL` without `XdsUpdate` for
/// a workload without xDS, say).
pub fn chaos_on(sites: impl IntoIterator<Item = Site>, p: f64) -> Result<Vec<RuleId>, FaultError> {
    if !compio_sim::is_simulation() {
        return Err(FaultError::NotSimulated);
    }
    if !(0.0..=1.0).contains(&p) {
        return Err(FaultError::Probability(p));
    }
    let registry = current_or_new();
    Ok(sites
        .into_iter()
        // The placeholder fault is never used: chaos picks one per fire.
        .map(|site| registry.add(Rule::new(site, placeholder(site)).probability(p), true))
        .collect())
}

/// How often an armed site was reached in this simulation, and how often a
/// rule fired there: one per site that a rule was ever injected for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SiteStats {
    /// The site.
    pub site: Site,
    /// Times the site was reached while it had rules.
    pub reached: u64,
    /// Times a rule fired there.
    pub fired: u64,
}

/// The counts of every armed site in the simulation running on this
/// thread, in site order; empty when no rule was ever injected. For the
/// simulation report.
#[doc(hidden)]
pub fn stats() -> Vec<SiteStats> {
    let Some(registry) = current() else {
        return Vec::new();
    };
    let counts = registry.counts.borrow();
    registry
        .forced
        .borrow()
        .iter()
        .map(|&site| {
            let (reached, fired) = counts.get(&site).copied().unwrap_or_default();
            SiteStats {
                site,
                reached,
                fired,
            }
        })
        .collect()
}

/// A random fault `site` takes, for [`chaos_on`]. The choices of the RPC
/// sites keep their order, so their seeds pick what they picked before.
fn chaos_fault(site: Site) -> Fault {
    use std::io::ErrorKind;
    let unavailable = || Fault::Status(Status::unavailable("injected by rt::sim::fault::chaos"));
    let delay = || Fault::Delay(Duration::from_millis(compio_sim::rand::range(1..1000)));
    let cancel = || Fault::Reset(u32::from(h2::Reason::CANCEL));
    let refused = || Fault::Reset(u32::from(h2::Reason::REFUSED_STREAM));
    let choices: &[fn() -> Fault] = match site {
        Site::ClientCall | Site::ClientMessage => &[unavailable, delay],
        Site::ServerCall => &[unavailable, delay, cancel],
        Site::ServerMessage => &[unavailable, cancel],
        Site::ServerConnection => &[delay, cancel, || Fault::GoAway],
        Site::ClientConnect => &[|| Fault::Io(ErrorKind::ConnectionRefused), delay],
        Site::ServerAccept => &[|| Fault::Io(ErrorKind::ConnectionAborted)],
        Site::Read | Site::Write => &[|| Fault::Io(ErrorKind::ConnectionReset), || Fault::Short],
        Site::Timer => &[delay],
        Site::TlsHandshake => &[|| Fault::Io(ErrorKind::ConnectionReset), delay],
        Site::ClientStream => &[refused, cancel, || Fault::GoAway],
        Site::ClientPick => &[unavailable],
        Site::ClientAttempt => &[unavailable, delay],
        Site::XdsUpdate => &[|| {
            Fault::Status(Status::invalid_argument(
                "injected by rt::sim::fault::chaos",
            ))
        }],
        Site::ServerShutdown => &[cancel],
    };
    choices[compio_sim::rand::range(0..choices.len() as u64) as usize]()
}

/// A fault `site` takes that draws nothing, as a chaos rule's placeholder
/// (never injected as such: chaos picks a fault per fire).
fn placeholder(site: Site) -> Fault {
    match site {
        Site::ClientCall | Site::ClientMessage | Site::ClientPick | Site::XdsUpdate => {
            Fault::Status(Status::unavailable(""))
        }
        Site::ServerCall | Site::ServerMessage | Site::ServerShutdown | Site::ClientStream => {
            Fault::Reset(u32::from(h2::Reason::CANCEL))
        }
        Site::ServerConnection => Fault::GoAway,
        Site::ClientConnect
        | Site::ServerAccept
        | Site::Read
        | Site::Write
        | Site::TlsHandshake => Fault::Io(std::io::ErrorKind::ConnectionReset),
        Site::Timer | Site::ClientAttempt => Fault::Delay(Duration::ZERO),
    }
}
