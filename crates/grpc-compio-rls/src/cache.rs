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
    /// When a call last asked for it.
    used: Instant,
    /// Before this, size pressure doesn't evict it.
    evictable_at: Instant,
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

/// Every entry, the lookups in flight, the throttle, and the size kept.
///
/// As in gRPC C++ (grpc/grpc master 9e14164c,
/// src/core/load_balancing/rls/rls.cc), a lookup in flight is kept apart
/// from the size-bounded entries (its `request_map_`): an entry is made or
/// updated when the lookup ends (`FindOrInsert`, rls.cc:1826), so evicting
/// entries never drops or repeats a lookup. A new entry is not evicted for
/// [`MIN_AGE`] (`kMinExpirationTime`, rls.cc:184, 1160, 1252).
#[derive(Debug)]
pub(crate) struct Cache {
    settings: Settings,
    entries: HashMap<KeyMap, Entry>,
    /// The keys whose lookup is in flight.
    pending: HashSet<KeyMap>,
    size: usize,
    throttle: Throttle,
    /// Bumped by every change calls can see.
    generation: u64,
}

/// How long a new entry is kept whatever the size limit.
const MIN_AGE: Duration = Duration::from_secs(5);

impl Cache {
    pub(crate) fn new(settings: Settings) -> Self {
        Cache {
            settings,
            entries: HashMap::new(),
            pending: HashSet::new(),
            size: 0,
            throttle: Throttle::default(),
            generation: 0,
        }
    }

    /// A call needs `keys` at `now`: the lookup to send, if one is due
    /// (rls.cc:1006-1029: no entry, or one stale and not backing off, and no
    /// lookup in flight). `random` (uniform in `[0, 1)`) decides
    /// throttling; a throttled lookup fails as an unanswered one would.
    pub(crate) fn request(&mut self, keys: &KeyMap, now: Instant, random: f64) -> Option<Lookup> {
        if self.pending.contains(keys) {
            return None;
        }
        let (reason, stale_header_data) = match self.entries.get_mut(keys) {
            None => (Reason::Miss, String::new()),
            Some(entry) => {
                entry.used = now;
                if entry.backing_off(now) && !entry.usable(now) {
                    return None;
                }
                if entry.usable(now) {
                    if now < entry.stale_at || entry.backing_off(now) {
                        return None;
                    }
                    let data = entry.answer.as_ref().map(|a| a.header_data.clone());
                    (Reason::Stale, data.unwrap_or_default())
                } else {
                    (Reason::Miss, String::new())
                }
            }
        };
        if self.throttle.throttle(now, random) {
            let status = Status::unavailable("RLS lookup throttled");
            self.failed(keys, status, now, 0.5);
            return None;
        }
        self.pending.insert(keys.clone());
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
        self.pending.remove(keys);
        let result = result.and_then(|answer| {
            if answer.targets.is_empty() {
                Err(Status::unavailable("RLS returned no targets"))
            } else {
                Ok(answer)
            }
        });
        match result {
            Ok(answer) => {
                let size = ENTRY_OVERHEAD + keys_size(keys) + answer_size(&answer);
                let Settings {
                    max_age, stale_age, ..
                } = self.settings;
                let entry = self.find_or_insert(keys, now);
                let old = std::mem::replace(&mut entry.size, size);
                entry.answer = Some(Rc::new(answer));
                entry.expires = later(now, max_age);
                entry.stale_at = later(now, stale_age);
                entry.backoff = None;
                entry.failures = 0;
                self.size = self.size - old + size;
                self.generation += 1;
                self.evict(keys, now);
            }
            Err(status) => self.failed(keys, status, now, random),
        }
    }

    fn failed(&mut self, keys: &KeyMap, status: Status, now: Instant, random: f64) {
        self.generation += 1;
        let entry = self.find_or_insert(keys, now);
        entry.failures += 1;
        let status = Status::unavailable(format!("RLS lookup failed: {}", status.message()));
        entry.backoff = Some((status, now + backoff(entry.failures, random)));
    }

    /// The entry of `keys`, made (with room made for it first, as far as
    /// entries may go) if there is none.
    fn find_or_insert(&mut self, keys: &KeyMap, now: Instant) -> &mut Entry {
        if !self.entries.contains_key(keys) {
            let size = ENTRY_OVERHEAD + keys_size(keys);
            self.shrink(self.settings.size_limit.saturating_sub(size), None, now);
            self.size += size;
            self.generation += 1;
            self.entries.insert(
                keys.clone(),
                Entry {
                    answer: None,
                    expires: now,
                    stale_at: now,
                    backoff: None,
                    failures: 0,
                    used: now,
                    evictable_at: later(now, MIN_AGE),
                    size,
                },
            );
        }
        let entry = self.entries.get_mut(keys).expect("there now");
        entry.used = now;
        entry
    }

    /// Drops the entries with nothing left to give at `now`: no usable
    /// answer and no back-off running (rls.cc, `ShouldRemove`). A lookup in
    /// flight for one makes it again when it ends.
    pub(crate) fn expire(&mut self, now: Instant) {
        let mut freed = 0;
        self.entries.retain(|_, e| {
            let keep = e.usable(now) || e.backing_off(now);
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
            .map(|e| {
                let backoff = e.backoff.as_ref().map(|(_, until)| *until);
                let expires = e.answer.as_ref().map(|_| e.expires);
                backoff.max(expires).unwrap_or(e.used)
            })
            .min()
    }

    /// While over the size limit, drops the least recently used entries,
    /// never `keep`.
    fn evict(&mut self, keep: &KeyMap, now: Instant) {
        self.shrink(self.settings.size_limit, Some(keep), now);
    }

    /// Drops the least recently used entries (never `keep`) until the size
    /// is at most `bytes`, stopping at the first one too young to evict
    /// (rls.cc, `MaybeShrinkSize`): the cache may stay over its limit
    /// until its entries are [`MIN_AGE`] old.
    fn shrink(&mut self, bytes: usize, keep: Option<&KeyMap>, now: Instant) {
        while self.size > bytes {
            let oldest = self
                .entries
                .iter()
                .filter(|(k, _)| Some(*k) != keep)
                .min_by_key(|(_, e)| e.used)
                .map(|(k, e)| (k.clone(), e.evictable_at));
            let Some((oldest, evictable_at)) = oldest else {
                break;
            };
            if now <= evictable_at {
                break;
            }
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
mod tests;
