//! The RLS cache: a sans-IO state machine owning every lookup's answer,
//! its age, its back-off after failures, and the throttle.
//!
//! The owner feeds it what calls need ([`Cache::request`]), lookup
//! answers ([`Cache::response`]) and the time ([`Cache::expire`] at
//! [`Cache::poll_timeout`]); it answers with the lookups to send. Calls
//! read [`EntryView`]s from the snapshot the owner publishes and decide
//! with [`decide`].

use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use grpc_compio::{Code, Status};

use crate::keys::KeyMap;
use crate::throttle::Throttle;

/// The first back-off after a failed lookup.
const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const BACKOFF_MULTIPLIER: f64 = 1.6;
const BACKOFF_JITTER: f64 = 0.2;
const BACKOFF_MAX: Duration = Duration::from_secs(120);
/// What an entry costs besides its keys, targets and header data.
const ENTRY_OVERHEAD: usize = 64;

/// Why a lookup is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reason {
    /// Nothing usable is cached.
    Miss,
    /// The cached answer is stale and is refreshed in the background.
    Stale,
}

/// A lookup to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Lookup {
    pub(crate) keys: KeyMap,
    pub(crate) reason: Reason,
    /// The header data of the stale answer, for a refresh.
    pub(crate) stale_header_data: String,
}

/// An answer of the lookup service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Answer {
    pub(crate) targets: Vec<String>,
    pub(crate) header_data: String,
}

/// What calls see of one entry.
#[derive(Debug, Clone)]
pub(crate) struct EntryView {
    /// The answer and when it stops being used.
    pub(crate) answer: Option<(Rc<Answer>, Instant)>,
    /// When a call using the answer should ask for a refresh.
    pub(crate) refresh_at: Instant,
    /// Calls fail with this status until the instant, unless the answer is
    /// still good.
    pub(crate) backoff: Option<(Status, Instant)>,
}

/// What a call does, from the entry of its keys.
#[derive(Debug, Clone)]
pub(crate) enum Pick {
    /// Goes to the answer's targets.
    Route(Rc<Answer>),
    /// Fails with this status (or goes to the default target).
    Fail(Status),
    /// Waits for a lookup.
    Wait,
}

/// What a call with this entry does at `now`.
pub(crate) fn decide(entry: Option<&EntryView>, now: Instant) -> Pick {
    let Some(entry) = entry else {
        return Pick::Wait;
    };
    if let Some((answer, expires)) = &entry.answer
        && now < *expires
    {
        return Pick::Route(answer.clone());
    }
    match &entry.backoff {
        Some((status, until)) if now < *until => Pick::Fail(status.clone()),
        _ => Pick::Wait,
    }
}

#[derive(Debug)]
struct Entry {
    answer: Option<Rc<Answer>>,
    expires: Instant,
    stale_at: Instant,
    backoff: Option<(Status, Instant)>,
    /// Failed lookups in a row.
    failures: u32,
    pending: bool,
    /// When a call last asked for it.
    used: Instant,
    size: usize,
}

impl Entry {
    fn view(&self) -> EntryView {
        EntryView {
            answer: self.answer.clone().map(|a| (a, self.expires)),
            refresh_at: self.stale_at,
            backoff: self.backoff.clone(),
        }
    }

    fn usable(&self, now: Instant) -> bool {
        self.answer.is_some() && now < self.expires
    }

    fn backing_off(&self, now: Instant) -> bool {
        self.backoff.as_ref().is_some_and(|(_, until)| now < *until)
    }
}

/// The cache's settings.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    pub(crate) max_age: Duration,
    pub(crate) stale_age: Duration,
    pub(crate) size_limit: usize,
}

/// Every entry, the throttle, and the size kept.
#[derive(Debug)]
pub(crate) struct Cache {
    settings: Settings,
    entries: HashMap<KeyMap, Entry>,
    size: usize,
    throttle: Throttle,
    /// Bumped by every change calls can see.
    generation: u64,
}

impl Cache {
    pub(crate) fn new(settings: Settings) -> Self {
        Cache {
            settings,
            entries: HashMap::new(),
            size: 0,
            throttle: Throttle::default(),
            generation: 0,
        }
    }

    /// A call needs `keys` at `now`: the lookup to send, if one is due.
    /// `random` (uniform in `[0, 1)`) decides throttling; a throttled
    /// lookup fails as an unanswered one would.
    pub(crate) fn request(&mut self, keys: &KeyMap, now: Instant, random: f64) -> Option<Lookup> {
        let entry = match self.entries.get_mut(keys) {
            Some(entry) => entry,
            None => {
                let size = ENTRY_OVERHEAD + keys_size(keys);
                self.generation += 1;
                self.size += size;
                self.entries.entry(keys.clone()).or_insert(Entry {
                    answer: None,
                    expires: now,
                    stale_at: now,
                    backoff: None,
                    failures: 0,
                    pending: false,
                    used: now,
                    size,
                })
            }
        };
        entry.used = now;
        if entry.pending || entry.backing_off(now) && !entry.usable(now) {
            return None;
        }
        let reason = if entry.usable(now) {
            if now < entry.stale_at || entry.backing_off(now) {
                return None;
            }
            Reason::Stale
        } else {
            Reason::Miss
        };
        if self.throttle.throttle(now, random) {
            let status = Status::unavailable("RLS lookup throttled");
            self.failed(keys, status, now, 0.5);
            return None;
        }
        let entry = self.entries.get_mut(keys).expect("the entry is there");
        entry.pending = true;
        let stale_header_data = match reason {
            Reason::Stale => entry
                .answer
                .as_ref()
                .map(|a| a.header_data.clone())
                .unwrap_or_default(),
            Reason::Miss => String::new(),
        };
        self.evict(keys);
        Some(Lookup {
            keys: keys.clone(),
            reason,
            stale_header_data,
        })
    }

    /// The lookup for `keys` ended at `now`. An answer with no targets is
    /// a failure. `random` (uniform in `[0, 1)`) jitters the back-off.
    pub(crate) fn response(
        &mut self,
        keys: &KeyMap,
        result: Result<Answer, Status>,
        now: Instant,
        random: f64,
    ) {
        // The service took the lookup unless it said it could not, or
        // never answered: errors it answers with still count as accepted.
        let rejected = matches!(
            &result,
            Err(s) if matches!(
                s.code(),
                Code::Unavailable | Code::ResourceExhausted | Code::DeadlineExceeded
            )
        );
        if !rejected {
            self.throttle.accepted(now);
        }
        let result = result.and_then(|answer| {
            if answer.targets.is_empty() {
                Err(Status::unavailable("RLS returned no targets"))
            } else {
                Ok(answer)
            }
        });
        let Some(entry) = self.entries.get_mut(keys) else {
            return; // Evicted meanwhile.
        };
        self.generation += 1;
        entry.pending = false;
        match result {
            Ok(answer) => {
                let size = ENTRY_OVERHEAD + keys_size(keys) + answer_size(&answer);
                self.size = self.size - entry.size + size;
                entry.size = size;
                entry.answer = Some(Rc::new(answer));
                entry.expires = later(now, self.settings.max_age);
                entry.stale_at = later(now, self.settings.stale_age);
                entry.backoff = None;
                entry.failures = 0;
                self.evict(keys);
            }
            Err(status) => self.failed(keys, status, now, random),
        }
    }

    fn failed(&mut self, keys: &KeyMap, status: Status, now: Instant, random: f64) {
        self.generation += 1;
        let entry = self.entries.get_mut(keys).expect("the entry is there");
        entry.pending = false;
        entry.failures += 1;
        let status = Status::unavailable(format!("RLS lookup failed: {}", status.message()));
        entry.backoff = Some((status, now + backoff(entry.failures, random)));
    }

    /// Drops the entries with nothing left to give at `now`: no usable
    /// answer, no back-off running and no lookup pending.
    pub(crate) fn expire(&mut self, now: Instant) {
        let mut freed = 0;
        self.entries.retain(|_, e| {
            let keep = e.pending || e.usable(now) || e.backing_off(now);
            if !keep {
                freed += e.size;
                self.generation += 1;
            }
            keep
        });
        self.size -= freed;
    }

    /// When an entry next expires or ends its back-off.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        self.entries
            .values()
            .filter(|e| !e.pending)
            .map(|e| {
                let backoff = e.backoff.as_ref().map(|(_, until)| *until);
                let expires = e.answer.as_ref().map(|_| e.expires);
                backoff.max(expires).unwrap_or(e.used)
            })
            .min()
    }

    /// While over the size limit, drops the least recently used entries,
    /// never `keep`.
    fn evict(&mut self, keep: &KeyMap) {
        while self.size > self.settings.size_limit {
            let oldest = self
                .entries
                .iter()
                .filter(|(k, _)| *k != keep)
                .min_by_key(|(_, e)| e.used)
                .map(|(k, _)| k.clone());
            let Some(oldest) = oldest else {
                break;
            };
            let entry = self.entries.remove(&oldest).expect("just found");
            self.generation += 1;
            self.size -= entry.size;
        }
    }

    /// What calls see of every entry.
    pub(crate) fn views(&self) -> HashMap<KeyMap, EntryView> {
        self.entries
            .iter()
            .map(|(k, e)| (k.clone(), e.view()))
            .collect()
    }

    /// Every target an answer names.
    pub(crate) fn targets(&self) -> HashSet<&str> {
        self.entries
            .values()
            .filter_map(|e| e.answer.as_ref())
            .flat_map(|a| a.targets.iter().map(String::as_str))
            .collect()
    }

    /// Changes with every change calls can see.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Bytes the entries take, as counted.
    #[cfg(test)]
    pub(crate) fn size(&self) -> usize {
        self.size
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}

fn keys_size(keys: &KeyMap) -> usize {
    keys.iter().map(|(k, v)| k.len() + v.len()).sum()
}

fn answer_size(answer: &Answer) -> usize {
    answer.targets.iter().map(String::len).sum::<usize>() + answer.header_data.len()
}

/// The back-off after `failures` failed lookups in a row: 1 s, times 1.6
/// for each further failure, at most 120 s, then ±20% by `random`.
fn backoff(failures: u32, random: f64) -> Duration {
    let base = BACKOFF_INITIAL.as_secs_f64() * BACKOFF_MULTIPLIER.powi(failures as i32 - 1);
    let base = base.min(BACKOFF_MAX.as_secs_f64());
    Duration::from_secs_f64(base * (1.0 + BACKOFF_JITTER * (2.0 * random - 1.0)))
}

/// `at` plus `after`, or a century on when that overflows the clock
/// (`Instant + Duration` panics; a configured `max_age` may be huge).
fn later(at: Instant, after: Duration) -> Instant {
    const CENTURY: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);
    at.checked_add(after)
        .unwrap_or_else(|| at + CENTURY.min(after))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: Duration = Duration::from_secs(1);

    fn keys(v: &str) -> KeyMap {
        [("k".to_owned(), v.to_owned())].into_iter().collect()
    }

    fn answer(target: &str) -> Answer {
        Answer {
            targets: vec![target.to_owned()],
            header_data: format!("data-{target}"),
        }
    }

    fn cache() -> Cache {
        Cache::new(Settings {
            max_age: 60 * SEC,
            stale_age: 30 * SEC,
            size_limit: 1 << 20,
        })
    }

    fn view(c: &Cache, k: &KeyMap) -> Option<EntryView> {
        c.views().get(k).cloned()
    }

    fn route(c: &Cache, k: &KeyMap, now: Instant) -> Option<String> {
        match decide(view(c, k).as_ref(), now) {
            Pick::Route(a) => Some(a.targets[0].clone()),
            _ => None,
        }
    }

    #[test]
    fn miss_then_answer_then_stale_refresh_then_expiry() {
        let mut c = cache();
        let t0 = Instant::now();
        let k = keys("a");
        assert!(matches!(decide(None, t0), Pick::Wait));
        let lookup = c.request(&k, t0, 0.9).unwrap();
        assert_eq!(lookup.reason, Reason::Miss);
        // Pending: no second lookup, calls wait.
        assert!(c.request(&k, t0, 0.9).is_none());
        assert!(matches!(decide(view(&c, &k).as_ref(), t0), Pick::Wait));

        c.response(&k, Ok(answer("t1")), t0 + SEC, 0.5);
        assert_eq!(route(&c, &k, t0 + SEC).as_deref(), Some("t1"));
        // Fresh: nothing to send.
        assert!(c.request(&k, t0 + 10 * SEC, 0.9).is_none());
        // Stale: a refresh with the old header data, while calls still route.
        let refresh = c.request(&k, t0 + 32 * SEC, 0.9).unwrap();
        assert_eq!(refresh.reason, Reason::Stale);
        assert_eq!(refresh.stale_header_data, "data-t1");
        assert!(c.request(&k, t0 + 32 * SEC, 0.9).is_none(), "one refresh");
        assert_eq!(route(&c, &k, t0 + 32 * SEC).as_deref(), Some("t1"));
        c.response(&k, Ok(answer("t2")), t0 + 33 * SEC, 0.5);
        assert_eq!(route(&c, &k, t0 + 34 * SEC).as_deref(), Some("t2"));
        // Expired: dropped, and calls wait for a new lookup.
        let late = t0 + 33 * SEC + 61 * SEC;
        assert_eq!(c.poll_timeout(), Some(t0 + 93 * SEC));
        assert!(route(&c, &k, late).is_none());
        c.expire(late);
        assert_eq!((c.len(), c.size()), (0, 0));
    }

    #[test]
    fn failures_back_off_exponentially() {
        let mut c = cache();
        let t0 = Instant::now();
        let k = keys("a");
        c.request(&k, t0, 0.9).unwrap();
        c.response(&k, Err(Status::internal("boom")), t0, 0.5);
        match decide(view(&c, &k).as_ref(), t0) {
            Pick::Fail(s) => {
                assert_eq!(s.code(), Code::Unavailable);
                assert!(s.message().contains("boom"), "{s:?}");
            }
            other => panic!("{other:?}"),
        }
        assert!(c.request(&k, t0 + SEC / 2, 0.9).is_none(), "backing off");
        // After 1 s (no jitter at 0.5) a lookup may go again.
        assert!(matches!(
            decide(view(&c, &k).as_ref(), t0 + SEC),
            Pick::Wait
        ));
        let t1 = t0 + SEC;
        c.request(&k, t1, 0.9).unwrap();
        c.response(&k, Err(Status::internal("again")), t1, 0.5);
        assert!(matches!(
            decide(view(&c, &k).as_ref(), t1 + 1500 * Duration::from_millis(1)),
            Pick::Fail(_)
        ));
        assert!(matches!(
            decide(view(&c, &k).as_ref(), t1 + 1600 * Duration::from_millis(1)),
            Pick::Wait
        ));
        // An empty answer is a failure too.
        let t2 = t1 + 2 * SEC;
        c.request(&k, t2, 0.9).unwrap();
        c.response(
            &k,
            Ok(Answer {
                targets: vec![],
                header_data: String::new(),
            }),
            t2,
            0.5,
        );
        assert!(matches!(decide(view(&c, &k).as_ref(), t2), Pick::Fail(_)));
        // Success resets the back-off.
        let t3 = t2 + 10 * SEC;
        c.request(&k, t3, 0.9).unwrap();
        c.response(&k, Ok(answer("t")), t3, 0.5);
        assert!(view(&c, &k).unwrap().backoff.is_none());
    }

    #[test]
    fn a_failed_refresh_keeps_the_answer() {
        let mut c = cache();
        let t0 = Instant::now();
        let k = keys("a");
        c.request(&k, t0, 0.9).unwrap();
        c.response(&k, Ok(answer("t1")), t0, 0.5);
        c.request(&k, t0 + 31 * SEC, 0.9).unwrap();
        c.response(&k, Err(Status::unavailable("down")), t0 + 31 * SEC, 0.5);
        assert_eq!(route(&c, &k, t0 + 31 * SEC).as_deref(), Some("t1"));
        // No new refresh while backing off.
        assert!(c.request(&k, t0 + 31 * SEC, 0.9).is_none());
        assert!(c.request(&k, t0 + 33 * SEC, 0.9).is_some());
    }

    #[test]
    fn backoff_grows_to_its_cap() {
        assert_eq!(backoff(1, 0.5), SEC);
        assert_eq!(backoff(2, 0.5), Duration::from_millis(1600));
        assert_eq!(backoff(30, 0.5), Duration::from_secs(120));
        assert_eq!(backoff(1, 0.0), Duration::from_millis(800));
        assert_eq!(backoff(1, 1.0), Duration::from_millis(1200));
    }

    #[test]
    fn throttled_lookups_back_off() {
        let mut c = cache();
        let t0 = Instant::now();
        // Eight unanswered lookups, then the throttle starts refusing.
        for i in 0..8 {
            c.request(&keys(&i.to_string()), t0, 0.99).unwrap();
        }
        let k = keys("x");
        assert!(c.request(&k, t0, 0.0).is_none());
        match decide(view(&c, &k).as_ref(), t0) {
            Pick::Fail(s) => assert!(s.message().contains("throttled"), "{s:?}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_huge_max_age_never_expires() {
        // `max_age` may be huge with a `stale_age`; adding it to now once
        // overflowed the clock and panicked.
        let mut c = Cache::new(Settings {
            max_age: Duration::MAX,
            stale_age: Duration::MAX,
            size_limit: 1 << 20,
        });
        let t0 = Instant::now();
        let k = keys("a");
        c.request(&k, t0, 0.9).unwrap();
        c.response(&k, Ok(answer("t")), t0, 0.5);
        c.expire(t0 + 1000 * SEC);
        assert!(view(&c, &k).is_some());
    }

    #[test]
    fn answered_errors_count_as_accepted() {
        let t0 = Instant::now();
        for (code, throttles) in [(Code::NotFound, false), (Code::Unavailable, true)] {
            let mut c = cache();
            for i in 0..20 {
                let k = keys(&i.to_string());
                c.request(&k, t0, 0.99).unwrap();
                c.response(&k, Err(Status::new(code, "no")), t0, 0.5);
            }
            let throttled = c.request(&keys("x"), t0, 0.5).is_none();
            assert_eq!(throttled, throttles, "{code:?}");
        }
    }

    #[test]
    fn size_limit_evicts_least_recently_used() {
        let mut c = Cache::new(Settings {
            max_age: 60 * SEC,
            stale_age: 60 * SEC,
            size_limit: 3 * (ENTRY_OVERHEAD + 2 + 2 + 7),
        });
        let t0 = Instant::now();
        for (i, k) in ["a", "b", "c"].into_iter().enumerate() {
            let at = t0 + SEC * i as u32;
            c.request(&keys(k), at, 0.9).unwrap();
            c.response(
                &keys(k),
                Ok(Answer {
                    targets: vec!["t".into()],
                    header_data: "123456".into(),
                }),
                at,
                0.5,
            );
        }
        assert_eq!(c.len(), 3);
        // "a" is used again, so "b" is the oldest when "d" comes.
        assert!(c.request(&keys("a"), t0 + 5 * SEC, 0.9).is_none());
        c.request(&keys("d"), t0 + 6 * SEC, 0.9).unwrap();
        c.response(
            &keys("d"),
            Ok(Answer {
                targets: vec!["t".into()],
                header_data: "123456".into(),
            }),
            t0 + 6 * SEC,
            0.5,
        );
        let mut left: Vec<_> = c.views().into_keys().map(|k| k["k"].clone()).collect();
        left.sort();
        assert_eq!(left, ["a", "c", "d"]);
        assert!(c.size() <= 3 * (ENTRY_OVERHEAD + 11));
        assert_eq!(c.targets(), ["t"].into_iter().collect());
    }

    #[test]
    fn an_answer_for_an_evicted_lookup_is_dropped() {
        let mut c = Cache::new(Settings {
            max_age: 60 * SEC,
            stale_age: 30 * SEC,
            size_limit: 1,
        });
        let t0 = Instant::now();
        let (a, b) = (keys("a"), keys("b"));
        c.request(&a, t0, 0.9).unwrap();
        // Too small for two entries: b's lookup evicts a's, in flight.
        c.request(&b, t0, 0.9).unwrap();
        assert!(view(&c, &a).is_none());
        let generation = c.generation();
        c.response(&a, Ok(answer("x")), t0, 0.9);
        assert_eq!(c.generation(), generation);
        assert!(view(&c, &a).is_none());
        // b's answer is kept.
        c.response(&b, Ok(answer("y")), t0, 0.9);
        assert_eq!(route(&c, &b, t0).as_deref(), Some("y"));
    }
}
