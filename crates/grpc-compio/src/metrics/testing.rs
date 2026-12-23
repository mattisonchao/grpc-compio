//! A recorder that keeps what it is given, for tests.

#[allow(clippy::wildcard_imports)]
use super::*;

/// A recorder that keeps what it is given, for tests: each recording as
/// (name, value, labels, optional labels).
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct TestRecorder {
    // Tests only; a lock is fine here.
    #[allow(clippy::disallowed_types)]
    pub(super) records: std::sync::Mutex<Vec<TestRecord>>,
    #[allow(clippy::disallowed_types)]
    pub(super) callbacks: std::sync::Mutex<Vec<(CallbackId, Arc<MetricsCallback>)>>,
}

/// One recording a [`TestRecorder`] kept.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct TestRecord {
    pub name: &'static str,
    pub value: f64,
    pub labels: Vec<String>,
    pub optional_labels: Vec<String>,
}

impl TestRecorder {
    /// What it kept, and forgets it.
    pub fn take(&self) -> Vec<TestRecord> {
        std::mem::take(&mut *self.records.lock().expect("not poisoned"))
    }

    /// The sum of every value recorded for `name`, without taking. For a
    /// gauge that adds up each recording too, not only the last one; read
    /// those with [`of`](Self::of).
    pub fn sum(&self, name: &str) -> f64 {
        self.records
            .lock()
            .expect("not poisoned")
            .iter()
            .filter(|r| r.name == name)
            .map(|r| r.value)
            .sum()
    }

    /// What was recorded for `name`, without taking.
    pub fn of(&self, name: &str) -> Vec<TestRecord> {
        self.records
            .lock()
            .expect("not poisoned")
            .iter()
            .filter(|r| r.name == name)
            .cloned()
            .collect()
    }

    pub(super) fn keep(
        &self,
        metric: &MetricDescriptor,
        value: f64,
        labels: &[&str],
        optional: &[&str],
    ) {
        let name = metric.name;
        self.records.lock().expect("not poisoned").push(TestRecord {
            name,
            value,
            labels: labels.iter().map(|l| (*l).to_owned()).collect(),
            optional_labels: optional.iter().map(|l| (*l).to_owned()).collect(),
        });
    }
}

impl MetricsRecorder for TestRecorder {
    fn add_counter(
        &self,
        metric: &MetricDescriptor,
        value: u64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.keep(metric, value as f64, labels, optional);
    }

    fn record_histogram(
        &self,
        metric: &MetricDescriptor,
        value: f64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.keep(metric, value, labels, optional);
    }

    fn record_gauge(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.keep(metric, value as f64, labels, optional);
    }

    fn add_up_down_counter(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.keep(metric, value as f64, labels, optional);
    }

    fn register_callback(&self, id: CallbackId, callback: Arc<MetricsCallback>) {
        self.callbacks
            .lock()
            .expect("not poisoned")
            .push((id, callback));
    }

    fn unregister_callback(&self, id: CallbackId) {
        self.callbacks
            .lock()
            .expect("not poisoned")
            .retain(|(i, _)| *i != id);
    }
}

impl TestRecorder {
    /// Runs the registered callbacks, as a plugin collecting does: what
    /// they report is kept as recordings.
    pub fn collect(&self) {
        let callbacks: Vec<Arc<MetricsCallback>> = self
            .callbacks
            .lock()
            .expect("not poisoned")
            .iter()
            .map(|(_, c)| c.clone())
            .collect();
        let mut reporter = Collector(self);
        for callback in callbacks {
            callback.run(&mut reporter);
        }
    }

    /// How many callbacks are registered.
    pub fn callbacks(&self) -> usize {
        self.callbacks.lock().expect("not poisoned").len()
    }
}

pub(super) struct Collector<'a>(&'a TestRecorder);

impl CallbackReporter for Collector<'_> {
    fn report(
        &mut self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional: &[&str],
    ) {
        self.0.keep(metric, value as f64, labels, optional);
    }
}
