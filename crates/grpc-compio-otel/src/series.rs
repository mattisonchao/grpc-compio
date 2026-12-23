//! Per-slot caches of nanometer handles. Label values are interned to
//! small ids, and handles are kept by those ids, so a call whose series
//! exist already allocates nothing and takes no lock: making a handle does
//! both, so it happens once per series and slot.
//!
//! Both are bounded, as nanometer has no cardinality cap of its own and
//! keeps a series for good: an interner keeps [`MAX`] values and a cache
//! [`MAX`] series, and the process makes at most [`PROCESS_MAX`] series of
//! a metric across every observer ([`admit`]). Past any of them, a call is
//! recorded in the cache's one overflow series, whose only attribute is
//! `otel.metric.overflow=true`, as the OpenTelemetry SDK does past its
//! cardinality limit.

use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};

use opentelemetry::{KeyValue, StringValue};

use crate::attributes;

/// How many values an interner keeps, and how many series a cache keeps.
pub(crate) const MAX: usize = 1024;

/// How many series of one metric the whole process makes, across its
/// observers (nanometer keeps a series for good, so observers made one
/// after another, each with its own bounds, could add up without end).
/// Past it, new series go to the overflow series, as past the
/// OpenTelemetry SDK's default cardinality limit (2000 series).
///
/// One less than that limit, so that with the overflow series a metric
/// stays within it: nanometer exports through an SDK observable counter,
/// and the SDK files a series past its limit under the same overflow
/// attribute, where it replaces the total ours exported.
pub(crate) const PROCESS_MAX: usize = 1999;

/// The series of each metric the process made, by name, as sorted
/// `key=value` lines.
// Read and written only when an observer makes handles for a series it has
// none for (a cold path), never per call: a lock is fine.
#[allow(clippy::disallowed_types)]
static MADE: Mutex<BTreeMap<&'static str, HashSet<String>>> = Mutex::new(BTreeMap::new());

/// `attributes` for a series of `metric`, if the process may make one more
/// of it (or made it already); `None` past [`PROCESS_MAX`].
pub(crate) fn admit(metric: &'static str, attributes: Vec<KeyValue>) -> Option<Vec<KeyValue>> {
    let mut lines: Vec<String> = attributes
        .iter()
        .map(|kv| format!("{}={}", kv.key, kv.value))
        .collect();
    lines.sort();
    let key = lines.join("\n");
    let mut made = MADE.lock().unwrap_or_else(PoisonError::into_inner);
    let series = made.entry(metric).or_default();
    if series.contains(&key) || series.len() < PROCESS_MAX {
        series.insert(key);
        Some(attributes)
    } else {
        None
    }
}

/// The attribute of an overflow series.
pub(crate) fn overflow() -> [KeyValue; 1] {
    [KeyValue::new("otel.metric.overflow", true)]
}

/// Label values by id, for one label of one observer.
#[derive(Debug, Default)]
pub(crate) struct Interner {
    ids: RefCell<HashMap<Box<str>, u32>>,
    values: RefCell<Vec<StringValue>>,
}

impl Interner {
    /// The id of `value`, given it on first sight; `None` once [`MAX`]
    /// values are kept and `value` isn't one of them.
    pub(crate) fn id(&self, value: &str) -> Option<u32> {
        let mut ids = self.ids.borrow_mut();
        if let Some(&id) = ids.get(value) {
            return Some(id);
        }
        let mut values = self.values.borrow_mut();
        if values.len() >= MAX {
            return None;
        }
        let id = u32::try_from(values.len()).expect("MAX fits in a u32");
        values.push(StringValue::from(Arc::<str>::from(value)));
        ids.insert(value.into(), id);
        Some(id)
    }

    /// The value of `id`.
    ///
    /// # Panics
    ///
    /// When `id` wasn't given by this interner.
    pub(crate) fn value(&self, id: u32) -> StringValue {
        self.values.borrow()[id as usize].clone()
    }

    /// The `grpc.method` id of `path` (`/package.Service/Method`), for an
    /// interner of method names: [`OTHER_METHOD`] once it is full, so that
    /// callers sending arbitrary paths can't grow the metrics (gRFC A66).
    pub(crate) fn method_id(&self, path: &str) -> u32 {
        self.id(path.strip_prefix('/').unwrap_or(path))
            .unwrap_or(OTHER_METHOD)
    }

    /// The `grpc.method` attribute of a [`method_id`](Self::method_id).
    pub(crate) fn method(&self, id: u32) -> KeyValue {
        let value = if id == OTHER_METHOD {
            StringValue::from(attributes::OTHER)
        } else {
            self.value(id)
        };
        KeyValue::new(attributes::METHOD, value)
    }
}

/// The method id of `other`: unregistered methods, generic calls, and
/// methods past the interner's bound.
pub(crate) const OTHER_METHOD: u32 = u32::MAX;

/// The handles of one kind of metric for one observer, by series.
#[derive(Debug)]
pub(crate) struct Cache<K, H> {
    handles: RefCell<HashMap<K, H>>,
    overflow: OnceCell<H>,
}

impl<K, H> Default for Cache<K, H> {
    fn default() -> Self {
        Cache {
            handles: RefCell::default(),
            overflow: OnceCell::new(),
        }
    }
}

impl<K: Eq + Hash, H> Cache<K, H> {
    /// Calls `f` with the handles of `key`, which `make` makes on first use.
    /// A `None` key (a label past its interner's bound), or a new key once
    /// [`MAX`] series are kept, gets the overflow handles: `make(None)`.
    pub(crate) fn with(
        &self,
        key: Option<K>,
        make: impl FnOnce(Option<&K>) -> H,
        f: impl FnOnce(&H),
    ) {
        if let Some(key) = key {
            let mut handles = self.handles.borrow_mut();
            if let Some(handle) = handles.get(&key) {
                f(handle);
                return;
            }
            if handles.len() < MAX {
                let handle = make(Some(&key));
                f(handles.entry(key).or_insert(handle));
                return;
            }
        }
        f(self.overflow.get_or_init(|| make(None)));
    }
}

#[cfg(test)]
mod tests;
