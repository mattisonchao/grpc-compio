//! Callback metrics: gauges a recorder asks for when it collects.

#[allow(clippy::wildcard_imports)]
use super::*;

impl CallbackId {
    pub(super) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        CallbackId(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// Where a [`MetricsCallback`] reports the values of its callback gauges.
pub trait CallbackReporter {
    /// Reports that callback gauge `metric` is `value` for these labels,
    /// given as in [`MetricsRecorder::record_gauge`].
    fn report(
        &mut self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    );
}

pub(super) type CallbackFn = dyn Fn(&mut dyn CallbackReporter) + Send + Sync;

impl MetricsCallback {
    /// The callback gauges it reports.
    pub fn metrics(&self) -> &[&'static MetricDescriptor] {
        &self.metrics
    }

    /// Runs it: it reports each of its gauges' values to `reporter`.
    pub fn run(&self, reporter: &mut dyn CallbackReporter) {
        (self.f)(reporter)
    }
}

impl fmt::Debug for MetricsCallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.metrics.iter().map(|d| d.name).collect();
        f.debug_struct("MetricsCallback")
            .field("metrics", &names)
            .finish()
    }
}

/// A callback registered with [`MetricsScope::register_callback`]: dropping
/// it unregisters the callback from every recorder.
#[must_use = "dropping it unregisters the callback"]
pub struct CallbackRegistration {
    pub(super) id: CallbackId,
    pub(super) recorders: Rc<[Arc<dyn MetricsRecorder>]>,
}

impl Drop for CallbackRegistration {
    fn drop(&mut self) {
        for recorder in self.recorders.iter() {
            recorder.unregister_callback(self.id);
        }
    }
}

impl fmt::Debug for CallbackRegistration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallbackRegistration")
            .field("id", &self.id)
            .finish()
    }
}

/// Puts the scope's target first in each report.
pub(super) struct Targeted<'a> {
    pub(super) target: &'a str,
    pub(super) inner: &'a mut dyn CallbackReporter,
}

impl CallbackReporter for Targeted<'_> {
    fn report(
        &mut self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        let mut all = Vec::with_capacity(labels.len() + 1);
        all.push(self.target);
        all.extend_from_slice(labels);
        self.inner.report(metric, value, &all, optional_labels);
    }
}
