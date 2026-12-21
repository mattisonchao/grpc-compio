//! The recorders and target that a channel's policies and subchannels, or an xDS client, record through.

#[allow(clippy::wildcard_imports)]
use super::*;

/// The recorders (a stats plugin's, and those [registered
/// globally](register_recorder)) and the `grpc.target` of what records
/// through them (a channel's policies and subchannels, an xDS client),
/// which it puts first in every recording. Without a recorder it records
/// nothing. Cheap to clone; it stays on its core.
#[derive(Clone)]
pub struct MetricsScope {
    pub(super) recorders: Rc<[Arc<dyn MetricsRecorder>]>,
    pub(super) target: Rc<str>,
    /// Whether recordings start with `target`: not a server's.
    pub(super) targeted: bool,
}

impl Default for MetricsScope {
    fn default() -> Self {
        MetricsScope {
            recorders: Rc::new([]),
            target: Rc::from(""),
            targeted: true,
        }
    }
}

impl MetricsScope {
    /// Records into `recorder`, with `grpc.target` set to `target`.
    pub fn new(recorder: Arc<dyn MetricsRecorder>, target: &str) -> Self {
        MetricsScope {
            recorders: Rc::new([recorder]),
            target: Rc::from(target),
            targeted: true,
        }
    }

    /// A channel's scope: its endpoint's recorder, if any, and the global
    /// ones enabled for `target` and `authority`.
    #[cfg(feature = "client")]
    pub(crate) fn for_channel(
        own: Option<Arc<dyn MetricsRecorder>>,
        target: &str,
        authority: &str,
    ) -> Self {
        let mut recorders = global_recorders(|r| r.is_enabled_for_channel(target, authority));
        recorders.extend(own);
        MetricsScope {
            recorders: recorders.into(),
            target: Rc::from(target),
            targeted: true,
        }
    }

    /// A server's scope: its own recorder, if any, and the global ones
    /// enabled for servers. Its recordings have no `grpc.target`.
    #[cfg(feature = "server")]
    pub(crate) fn for_server(own: Option<Arc<dyn MetricsRecorder>>) -> Self {
        let mut recorders = global_recorders(|r| r.is_enabled_for_server());
        recorders.extend(own);
        MetricsScope {
            recorders: recorders.into(),
            target: Rc::from(""),
            targeted: false,
        }
    }

    /// The same recorders, without `grpc.target`: for metrics that have
    /// none, as gRFC A80's.
    #[cfg(feature = "client")]
    pub(crate) fn untargeted(&self) -> Self {
        MetricsScope {
            targeted: false,
            ..self.clone()
        }
    }

    /// Records nothing.
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Whether there is a recorder.
    pub fn is_enabled(&self) -> bool {
        !self.recorders.is_empty()
    }

    /// The `grpc.target` it records.
    pub fn target(&self) -> &str {
        &self.target
    }

    /// Adds `value` to counter `metric`, whose labels after `grpc.target`
    /// are `labels`.
    pub fn add_counter(
        &self,
        metric: &MetricDescriptor,
        value: u64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if self.is_enabled() {
            let labels = self.with_target(labels);
            for recorder in self.recorders.iter() {
                recorder.add_counter(metric, value, &labels, optional_labels);
            }
        }
    }

    /// Records `value` in histogram `metric`, whose labels after
    /// `grpc.target` are `labels`.
    pub fn record_histogram(
        &self,
        metric: &MetricDescriptor,
        value: f64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if self.is_enabled() {
            let labels = self.with_target(labels);
            for recorder in self.recorders.iter() {
                recorder.record_histogram(metric, value, &labels, optional_labels);
            }
        }
    }

    /// Sets gauge `metric`, whose labels after `grpc.target` are `labels`,
    /// to `value`.
    pub fn record_gauge(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if self.is_enabled() {
            let labels = self.with_target(labels);
            for recorder in self.recorders.iter() {
                recorder.record_gauge(metric, value, &labels, optional_labels);
            }
        }
    }

    /// Adds `value` to up/down counter `metric`, whose labels after
    /// `grpc.target` are `labels`.
    pub fn add_up_down_counter(
        &self,
        metric: &MetricDescriptor,
        value: i64,
        labels: &[&str],
        optional_labels: &[&str],
    ) {
        if self.is_enabled() {
            let labels = self.with_target(labels);
            for recorder in self.recorders.iter() {
                recorder.add_up_down_counter(metric, value, &labels, optional_labels);
            }
        }
    }

    /// Registers `f` with every recorder, as the callback of the callback
    /// gauges `metrics` ([gRFC A79]): each time a plugin collects them, `f`
    /// reports their values, with the labels after `grpc.target`. Dropping
    /// the registration unregisters it. `f` runs on the plugin's thread, so
    /// it reads shared state (atomics, a snapshot), not a core's.
    ///
    /// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
    pub fn register_callback(
        &self,
        metrics: &[&'static MetricDescriptor],
        f: impl Fn(&mut dyn CallbackReporter) + Send + Sync + 'static,
    ) -> CallbackRegistration {
        let id = CallbackId::next();
        if self.is_enabled() {
            let target: Option<Arc<str>> = self.targeted.then(|| Arc::from(&*self.target));
            let callback = Arc::new(MetricsCallback {
                metrics: metrics.to_vec(),
                f: Box::new(move |inner: &mut dyn CallbackReporter| match &target {
                    Some(target) => f(&mut Targeted { target, inner }),
                    None => f(inner), // coverage: unreachable (untargeted scopes are crate-private and register no callbacks)
                }),
            });
            for recorder in self.recorders.iter() {
                recorder.register_callback(id, callback.clone());
            }
        }
        CallbackRegistration {
            id,
            recorders: self.recorders.clone(),
        }
    }

    pub(super) fn with_target<'a>(&'a self, labels: &[&'a str]) -> Vec<&'a str> {
        let mut all = Vec::with_capacity(labels.len() + 1);
        if self.targeted {
            all.push(&*self.target);
        }
        all.extend_from_slice(labels);
        all
    }
}

impl fmt::Debug for MetricsScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsScope")
            .field("recorders", &self.recorders.len())
            .field("target", &self.target)
            .finish()
    }
}
