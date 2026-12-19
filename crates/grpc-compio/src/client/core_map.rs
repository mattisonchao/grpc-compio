//! The state machine of a [`CoreAwareChannel`](super::CoreAwareChannel):
//! what it knows of the server's placement and core ports, when to fetch
//! them again, and which core each route key goes to.
//!
//! Sans-IO: its driver fetches the placement, runs the timer and publishes
//! the routes; this only decides.
//!
//! - The first call starts a fetch. Until one succeeds, every call goes to
//!   the shared port, and the server redirects it.
//! - A failed fetch is retried with backoff.
//! - A call the server redirected comes back stamped with the server's
//!   placement (`cores.version`). A stamp newer than what the channel
//!   routes by starts a fetch, at most one per `min_interval`. So does any
//!   stamp on a call sent straight to a core port: the channel thought that
//!   core owned the key, so its view is wrong even if the placement looks
//!   the same (a server restarted with its core ports reassigned, or its
//!   bucket table back at an older version).
//! - A core port that fails to connect is skipped (its calls go to the
//!   shared port) for a backoff delay, then tried again. It also starts a
//!   fetch, as above: after a restart the core ports may have moved.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::owner::backoff::{Backoff, BackoffConfig};
use crate::routing::service::Report;
use crate::routing::{CoreId, PlacementSpec};

/// What happened, as the driver saw it.
#[derive(Debug, Clone)]
pub(crate) enum Event {
    /// A call needs routes: the first one starts the first fetch.
    Start,
    /// A fetch answered.
    Fetched(Report),
    /// A fetch failed.
    FetchFailed,
    /// A call came back stamped with the server's placement. `direct`: it
    /// went straight to a core port, which should have owned its key.
    Stamped {
        cores: u32,
        version: u64,
        direct: bool,
    },
    /// Connecting to `port`, the port `core` had when a call chose it,
    /// failed. A failure of a port the core no longer has (a call that
    /// started before a refetch moved it) is ignored.
    CoreFailed { core: CoreId, port: u16 },
    /// The deadline from [`CoreMap::poll_timeout`] passed.
    Timer,
}

/// What the driver must do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// Fetch the placement; answer with `Fetched` or `FetchFailed`.
    Fetch,
    /// The routes changed: publish [`CoreMap::routes`] for calls.
    Publish,
}

/// Where a call goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    /// Straight to this core's own port.
    Core(CoreId, u16),
    /// To the shared port; the server redirects it if needed.
    Shared,
}

/// What calls route by: the placement, and each core's port when usable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Routes {
    pub(crate) spec: Option<PlacementSpec>,
    pub(crate) ports: Vec<Option<u16>>,
}

impl Routes {
    /// Where the call with route key `key` goes.
    pub(crate) fn route(&self, key: u64) -> Route {
        let Some(spec) = &self.spec else {
            return Route::Shared;
        };
        let core = spec.core(key);
        match self.ports.get(core.index()).copied().flatten() {
            Some(port) => Route::Core(core, port),
            None => Route::Shared,
        }
    }
}

/// The settings of a [`CoreMap`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    /// The least time between two fetches that stamps asked for.
    pub(crate) min_interval: Duration,
    /// Retries of failed fetches.
    pub(crate) backoff: BackoffConfig,
    /// How long a core port that failed is skipped at first.
    pub(crate) core_backoff: BackoffConfig,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            min_interval: Duration::from_secs(1),
            backoff: BackoffConfig::default(),
            core_backoff: BackoffConfig::default(),
        }
    }
}

pub(crate) struct CoreMap {
    settings: Settings,
    started: bool,
    fetching: bool,
    /// The latest report.
    report: Option<Report>,
    /// A fetch is wanted: none has worked yet, or a newer placement was
    /// stamped on a call.
    wanted: bool,
    /// The newest stamp seen.
    stamp: Option<(u32, u64)>,
    /// When the next fetch may start.
    not_before: Option<Instant>,
    backoff: Backoff,
    /// Core ports skipped until a time, each with its own backoff.
    down: BTreeMap<CoreId, (Instant, Backoff)>,
    /// The cores the last published routes skip.
    shown_skipped: Vec<CoreId>,
    seed: u64,
}

impl CoreMap {
    pub(crate) fn new(settings: Settings, seed: u64) -> Self {
        CoreMap {
            settings,
            started: false,
            fetching: false,
            report: None,
            wanted: false,
            stamp: None,
            not_before: None,
            backoff: Backoff::new(settings.backoff, seed),
            down: BTreeMap::new(),
            shown_skipped: Vec::new(),
            seed,
        }
    }

    pub(crate) fn handle(&mut self, event: Event, now: Instant, actions: &mut Vec<Action>) {
        match event {
            Event::Start => {
                if !self.started {
                    self.started = true;
                    self.wanted = true;
                }
            }
            Event::Fetched(report) => {
                self.fetching = false;
                self.backoff.reset();
                self.not_before = Some(now + self.settings.min_interval);
                if self.report.as_ref() != Some(&report) {
                    // Ports that changed get a fresh chance.
                    let old = self.report.as_ref().map(|r| r.ports.clone());
                    self.down.retain(|core, _| {
                        old.as_ref().and_then(|o| o.get(core.index()).copied())
                            == Some(report.ports.get(core.index()).copied().flatten())
                    });
                    self.report = Some(report);
                    actions.push(Action::Publish);
                }
                // A stamp newer than what came back asks again, later.
                self.wanted = self
                    .stamp
                    .is_some_and(|(cores, version)| self.is_newer(cores, version));
            }
            Event::FetchFailed => {
                self.fetching = false;
                self.not_before = Some(now + self.backoff.next_delay());
                self.wanted = true;
            }
            Event::Stamped {
                cores,
                version,
                direct,
            } => {
                if self.is_newer(cores, version) {
                    self.stamp = Some((cores, version));
                    self.wanted = true;
                } else if direct {
                    // The placement looks the same, but the core this
                    // channel chose didn't own the key.
                    self.wanted = true;
                }
            }
            Event::CoreFailed { core, port } => {
                let current = self
                    .report
                    .as_ref()
                    .and_then(|r| r.ports.get(core.index()).copied().flatten());
                // A port already replaced is not the core's any more:
                // skipping the core would skip its new port, which works.
                if current == Some(port) {
                    let (until, backoff) = self.down.entry(core).or_insert_with(|| {
                        let seed = self.seed ^ u64::from(core.get()).wrapping_mul(0x9e37_79b9);
                        (now, Backoff::new(self.settings.core_backoff, seed))
                    });
                    if *until <= now {
                        *until = now + backoff.next_delay();
                    }
                    // The port may have moved (a restart): ask the server.
                    self.wanted = true;
                }
            }
            Event::Timer => {}
        }
        let skipped = self.skipped(now);
        if skipped != self.shown_skipped {
            self.shown_skipped = skipped;
            if !actions.contains(&Action::Publish) {
                actions.push(Action::Publish);
            }
        }
        if self.wanted && !self.fetching && self.not_before.is_none_or(|t| t <= now) {
            self.fetching = true;
            // This fetch answers the stamps seen so far.
            self.stamp = None;
            actions.push(Action::Fetch);
        }
    }

    /// Whether the stamp names a newer placement than the one in use.
    fn is_newer(&self, cores: u32, version: u64) -> bool {
        match &self.report {
            None => true,
            Some(report) => report.cores != cores || version > report.version,
        }
    }

    /// The cores whose ports are skipped at `now`.
    fn skipped(&self, now: Instant) -> Vec<CoreId> {
        self.down
            .iter()
            .filter(|(_, (until, _))| *until > now)
            .map(|(core, _)| *core)
            .collect()
    }

    /// When the driver must send [`Event::Timer`].
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        let fetch = (self.wanted && !self.fetching)
            .then_some(self.not_before)
            .flatten();
        // The end of each skip the published routes show.
        let core = self
            .shown_skipped
            .iter()
            .filter_map(|core| self.down.get(core))
            .map(|(until, _)| *until)
            .min();
        [fetch, core].into_iter().flatten().min()
    }

    /// The routes calls should use at `now`.
    pub(crate) fn routes(&self, now: Instant) -> Routes {
        let Some(report) = &self.report else {
            return Routes::default();
        };
        let ports = (0..report.cores)
            .map(CoreId::new)
            .map(|core| {
                let skipped = self.down.get(&core).is_some_and(|(until, _)| *until > now);
                report
                    .ports
                    .get(core.index())
                    .copied()
                    .flatten()
                    .filter(|_| !skipped)
            })
            .collect();
        Routes {
            spec: report.spec.clone(),
            ports,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::routing::{BucketTable, HashPlacement};

    const SEC: Duration = Duration::from_secs(1);

    fn fixed(initial: Duration) -> BackoffConfig {
        BackoffConfig {
            initial,
            multiplier: 2.0,
            jitter: 0.0,
            max: Duration::from_secs(60),
        }
    }

    fn settings() -> Settings {
        Settings {
            min_interval: SEC,
            backoff: fixed(SEC),
            core_backoff: fixed(5 * SEC),
        }
    }

    fn hash_report(cores: u32, ports: &[Option<u16>]) -> Report {
        Report {
            core: CoreId::new(0),
            ports: ports.to_vec(),
            spec: Some(PlacementSpec::Hash(HashPlacement::new(cores))),
            cores,
            version: 0,
        }
    }

    fn bucket_report(version: u64, owners: &[u32]) -> Report {
        let owners = owners.iter().copied().map(CoreId::new).collect();
        Report {
            core: CoreId::new(0),
            ports: vec![Some(7000), Some(7001)],
            spec: Some(PlacementSpec::Buckets(Arc::new(BucketTable::from_owners(
                2, version, owners,
            )))),
            cores: 2,
            version,
        }
    }

    struct Harness {
        map: CoreMap,
        t0: Instant,
    }

    impl Harness {
        fn new() -> Self {
            Harness {
                map: CoreMap::new(settings(), 1),
                t0: Instant::now(),
            }
        }

        fn at(&self, secs: f64) -> Instant {
            self.t0 + Duration::from_secs_f64(secs)
        }

        fn on(&mut self, secs: f64, event: Event) -> Vec<Action> {
            let mut actions = Vec::new();
            let now = self.at(secs);
            self.map.handle(event, now, &mut actions);
            actions
        }
    }

    #[test]
    fn first_call_fetches_once() {
        let mut h = Harness::new();
        assert_eq!(h.map.routes(h.t0).route(1), Route::Shared);
        assert_eq!(h.map.poll_timeout(), None);
        assert_eq!(h.on(0.0, Event::Start), [Action::Fetch]);
        assert_eq!(h.on(0.0, Event::Start), []);
        let report = hash_report(4, &[Some(7000), Some(7001), Some(7002), Some(7003)]);
        assert_eq!(h.on(0.1, Event::Fetched(report)), [Action::Publish]);
        let routes = h.map.routes(h.at(0.1));
        let placement = HashPlacement::new(4);
        for key in 0..100 {
            let core = placement.core(key);
            assert_eq!(
                routes.route(key),
                Route::Core(core, 7000 + core.get() as u16)
            );
        }
        assert_eq!(h.map.poll_timeout(), None);
    }

    #[test]
    fn failed_fetch_retries_with_backoff() {
        let mut h = Harness::new();
        assert_eq!(h.on(0.0, Event::Start), [Action::Fetch]);
        assert_eq!(h.on(0.0, Event::FetchFailed), []);
        assert_eq!(h.map.poll_timeout(), Some(h.at(1.0)));
        // Early timers do nothing.
        assert_eq!(h.on(0.5, Event::Timer), []);
        assert_eq!(h.on(1.0, Event::Timer), [Action::Fetch]);
        assert_eq!(h.on(1.0, Event::FetchFailed), []);
        // The next wait doubles.
        assert_eq!(h.map.poll_timeout(), Some(h.at(3.0)));
        assert_eq!(h.on(3.0, Event::Timer), [Action::Fetch]);
        let report = hash_report(2, &[Some(1), Some(2)]);
        assert_eq!(h.on(3.0, Event::Fetched(report)), [Action::Publish]);
        assert_eq!(h.map.poll_timeout(), None);
    }

    #[test]
    fn calls_stay_shared_without_a_spec_or_port() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        let mut custom = hash_report(2, &[Some(7000), Some(7001)]);
        custom.spec = None;
        h.on(0.0, Event::Fetched(custom));
        assert_eq!(h.map.routes(h.t0).route(5), Route::Shared);

        let placement = HashPlacement::new(2);
        let on_1 = (0..)
            .find(|&k| placement.core(k) == CoreId::new(1))
            .unwrap();
        let on_0 = (0..)
            .find(|&k| placement.core(k) == CoreId::new(0))
            .unwrap();
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(0.0, Event::Fetched(hash_report(2, &[Some(7000), None])));
        let routes = h.map.routes(h.t0);
        assert_eq!(routes.route(on_1), Route::Shared);
        assert_eq!(routes.route(on_0), Route::Core(CoreId::new(0), 7000));
    }

    #[test]
    fn newer_stamp_refetches_after_the_min_interval() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(0.0, Event::Fetched(bucket_report(3, &[0, 1, 0, 1])));
        // The same or an older placement: nothing to do.
        let same = Event::Stamped {
            cores: 2,
            version: 3,
            direct: false,
        };
        assert_eq!(h.on(0.2, same), []);
        let older = Event::Stamped {
            cores: 2,
            version: 1,
            direct: false,
        };
        assert_eq!(h.on(0.2, older), []);
        assert_eq!(h.map.poll_timeout(), None);
        // A newer one, too soon after the last fetch: waits.
        let newer = Event::Stamped {
            cores: 2,
            version: 4,
            direct: false,
        };
        assert_eq!(h.on(0.5, newer.clone()), []);
        assert_eq!(h.map.poll_timeout(), Some(h.at(1.0)));
        // More stamps don't add fetches.
        assert_eq!(h.on(0.6, newer.clone()), []);
        assert_eq!(h.on(1.0, Event::Timer), [Action::Fetch]);
        assert_eq!(h.on(1.1, newer), []);
        let moved = bucket_report(4, &[1, 1, 0, 1]);
        assert_eq!(h.on(1.2, Event::Fetched(moved)), [Action::Publish]);
        assert_eq!(h.map.poll_timeout(), None);
        let routes = h.map.routes(h.at(1.2));
        let table = BucketTable::from_owners(2, 4, [1, 1, 0, 1].map(CoreId::new).to_vec());
        for key in 0..100 {
            let core = table.core(key);
            assert_eq!(
                routes.route(key),
                Route::Core(core, 7000 + core.get() as u16)
            );
        }
    }

    #[test]
    fn a_core_count_change_refetches() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(0.0, Event::Fetched(hash_report(2, &[Some(1), Some(2)])));
        let restarted = Event::Stamped {
            cores: 4,
            version: 0,
            direct: false,
        };
        assert_eq!(h.on(2.0, restarted), [Action::Fetch]);
    }

    #[test]
    fn stamp_during_a_fetch_newer_than_its_answer_asks_again() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        let stamp = Event::Stamped {
            cores: 2,
            version: 5,
            direct: false,
        };
        assert_eq!(h.on(0.0, stamp), []);
        // The answer was made before the change the stamp saw.
        let actions = h.on(0.1, Event::Fetched(bucket_report(4, &[0, 1])));
        assert_eq!(actions, [Action::Publish]);
        assert_eq!(h.map.poll_timeout(), Some(h.at(1.1)));
        assert_eq!(h.on(1.1, Event::Timer), [Action::Fetch]);
        assert_eq!(
            h.on(1.2, Event::Fetched(bucket_report(5, &[1, 0]))),
            [Action::Publish]
        );
        assert_eq!(h.map.poll_timeout(), None);
    }

    #[test]
    fn same_report_publishes_nothing() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(0.0, Event::Fetched(bucket_report(1, &[0, 1])));
        h.on(
            0.5,
            Event::Stamped {
                cores: 2,
                version: 2,
                direct: false,
            },
        );
        assert_eq!(h.on(1.0, Event::Timer), [Action::Fetch]);
        assert_eq!(h.on(1.0, Event::Fetched(bucket_report(1, &[0, 1]))), []);
        // The stamp was answered: no fetching in a loop.
        assert_eq!(h.map.poll_timeout(), None);
    }

    #[test]
    fn failed_core_port_is_skipped_then_retried() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(
            0.0,
            Event::Fetched(hash_report(2, &[Some(7000), Some(7001)])),
        );
        let placement = HashPlacement::new(2);
        let on_1 = (0..)
            .find(|&k| placement.core(k) == CoreId::new(1))
            .unwrap();
        let core1 = Route::Core(CoreId::new(1), 7001);
        assert_eq!(h.map.routes(h.at(0.0)).route(on_1), core1);

        // Skipped, and the placement is fetched again in case the port moved
        // (that fetch stays in flight here).
        assert_eq!(
            h.on(
                1.0,
                Event::CoreFailed {
                    core: CoreId::new(1),
                    port: 7001
                }
            ),
            [Action::Publish, Action::Fetch]
        );
        assert_eq!(h.map.routes(h.at(1.0)).route(on_1), Route::Shared);
        // Failures reported while it is skipped don't extend the skip.
        assert_eq!(
            h.on(
                2.0,
                Event::CoreFailed {
                    core: CoreId::new(1),
                    port: 7001
                }
            ),
            []
        );
        assert_eq!(h.map.poll_timeout(), Some(h.at(6.0)));
        assert_eq!(h.on(6.0, Event::Timer), [Action::Publish]);
        assert_eq!(h.map.routes(h.at(6.0)).route(on_1), core1);
        assert_eq!(h.map.poll_timeout(), None);
        // Failing again skips it for longer.
        assert_eq!(
            h.on(
                7.0,
                Event::CoreFailed {
                    core: CoreId::new(1),
                    port: 7001
                }
            ),
            [Action::Publish]
        );
        assert_eq!(h.map.poll_timeout(), Some(h.at(17.0)));
    }

    #[test]
    fn a_redirected_direct_call_refetches_even_the_same_placement() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(0.0, Event::Fetched(bucket_report(3, &[0, 1, 0, 1])));
        let same = |direct| Event::Stamped {
            cores: 2,
            version: 3,
            direct,
        };
        // Through the shared port, a redirect is expected: nothing to do.
        assert_eq!(h.on(2.0, same(false)), []);
        // Sent straight to the core this channel chose, it says that choice
        // was wrong (ports reassigned on a restart, or a bucket table that
        // went back to an older version).
        assert_eq!(h.on(2.0, same(true)), [Action::Fetch]);
        // A restarted server at version 1: the answer is taken, though older.
        let reset = bucket_report(1, &[1, 0, 1, 0]);
        assert_eq!(h.on(2.1, Event::Fetched(reset)), [Action::Publish]);
        assert_eq!(h.map.poll_timeout(), None);
    }

    #[test]
    fn a_failed_core_port_learns_where_the_ports_went() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(
            0.0,
            Event::Fetched(hash_report(2, &[Some(7000), Some(7001)])),
        );
        assert_eq!(
            h.on(
                2.0,
                Event::CoreFailed {
                    core: CoreId::new(1),
                    port: 7001
                }
            ),
            [Action::Publish, Action::Fetch]
        );
        // The server came back with new core ports: both are used at once.
        let actions = h.on(
            2.1,
            Event::Fetched(hash_report(2, &[Some(8000), Some(8001)])),
        );
        assert_eq!(actions, [Action::Publish]);
        let routes = h.map.routes(h.at(2.1));
        assert_eq!(routes.ports, [Some(8000), Some(8001)]);
        // A failure while a fetch is too recent waits for the interval.
        assert_eq!(
            h.on(
                2.5,
                Event::CoreFailed {
                    core: CoreId::new(0),
                    port: 8000
                }
            ),
            [Action::Publish]
        );
        assert_eq!(h.map.poll_timeout(), Some(h.at(3.1)));
        assert_eq!(h.on(3.1, Event::Timer), [Action::Fetch]);
    }

    #[test]
    fn a_failure_of_a_replaced_port_is_ignored() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(
            0.0,
            Event::Fetched(hash_report(2, &[Some(7000), Some(7001)])),
        );
        // A restart moved the ports, and the channel learned them.
        h.on(
            1.0,
            Event::Fetched(hash_report(2, &[Some(8000), Some(8001)])),
        );
        // A call that chose the old port of core 0 before the refetch fails
        // only now: core 0's new port is not skipped, and nothing is
        // fetched.
        let stale = Event::CoreFailed {
            core: CoreId::new(0),
            port: 7000,
        };
        assert_eq!(h.on(2.5, stale), []);
        assert_eq!(h.map.routes(h.at(2.5)).ports, [Some(8000), Some(8001)]);
        assert_eq!(h.map.poll_timeout(), None);
    }

    #[test]
    fn a_new_port_clears_the_skip() {
        let mut h = Harness::new();
        h.on(0.0, Event::Start);
        h.on(
            0.0,
            Event::Fetched(hash_report(2, &[Some(7000), Some(7001)])),
        );
        h.on(
            0.5,
            Event::CoreFailed {
                core: CoreId::new(1),
                port: 7001,
            },
        );
        h.on(
            1.0,
            Event::Stamped {
                cores: 2,
                version: 1,
                direct: false,
            },
        );
        let mut moved = hash_report(2, &[Some(7000), Some(8001)]);
        moved.version = 1;
        let actions = h.on(1.0, Event::Fetched(moved));
        assert_eq!(actions, [Action::Publish]);
        let routes = h.map.routes(h.at(1.0));
        assert_eq!(routes.ports, [Some(7000), Some(8001)]);
    }
}
