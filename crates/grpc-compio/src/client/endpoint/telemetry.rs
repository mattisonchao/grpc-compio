use super::*;

impl Endpoint {
    /// Reports channels made from this endpoint to `channelz`: the channel,
    /// with its calls, state and trace; a subchannel for each address, with
    /// its own; and each connection, with its streams and messages. A
    /// balanced channel takes this setting from its first endpoint (or its
    /// template). Without it, the channel counts nothing.
    pub fn channelz(mut self, channelz: &crate::channelz::Channelz) -> Self {
        self.channelz = Some(channelz.clone());
        self
    }

    pub(crate) fn channelz_value(&self) -> Option<&crate::channelz::Channelz> {
        self.channelz.as_ref()
    }

    /// Has `observer` see every call on the channels made from this
    /// endpoint, after the observers added before it: for metrics, tracing
    /// and logging. See [`Channel::observer`](super::super::Channel::observer),
    /// which adds an observer to one channel. A balanced channel takes this
    /// setting from its first endpoint (or its template).
    ///
    /// The endpoint is `Send`, so `observer` must be too: channels on every
    /// core share it. An observer that isn't `Send` goes on each core's
    /// channel with [`Channel::observer`](super::super::Channel::observer).
    pub fn observer(mut self, observer: impl crate::service::CallObserver + Send + Sync) -> Self {
        self.observers.push(observer);
        self
    }

    pub(crate) fn observers_value(&self) -> &super::super::observe::EndpointObservers {
        &self.observers
    }

    /// Has the channels made from this endpoint write each call attempt's
    /// trace context into its request metadata with `propagator`, for
    /// distributed tracing (gRFC A72): it runs once per attempt, retries
    /// and hedges included, inside the attempt's `grpc.client.attempt`
    /// span. `grpc-compio-otel`'s `OtelPropagator` sends OpenTelemetry's
    /// context as W3C `traceparent` or `grpc-trace-bin`. A balanced channel
    /// takes this setting from its first endpoint (or its template).
    pub fn trace_propagator(mut self, propagator: impl crate::service::TracePropagator) -> Self {
        self.trace_propagator = Some(crate::service::Propagator::new(propagator));
        self
    }

    pub(crate) fn trace_propagator_value(&self) -> Option<&crate::service::Propagator> {
        self.trace_propagator.as_ref()
    }

    /// This endpoint without its observers: for the channels a channel
    /// that observes its calls itself opens underneath.
    pub(crate) fn without_observers(mut self) -> Self {
        self.observers = Default::default();
        self
    }

    /// This endpoint without its concurrency and rate limits: for the
    /// channels under a core-aware channel, which keeps the limits itself.
    pub(crate) fn without_limits(mut self) -> Self {
        self.concurrency_limit = None;
        self.rate_limit = None;
        self
    }

    /// Has the load-balancing policies of channels made from this endpoint
    /// record their metrics into `recorder` (gRFC A78's pick_first and
    /// weighted_round_robin metrics; see [`metrics`](crate::metrics)). A
    /// balanced channel takes this setting from its first endpoint (or its
    /// template). Their `grpc.target` is the
    /// [`metrics_target`](Self::metrics_target), by default the target
    /// [`Channel::from_target`](super::super::Channel::from_target) was given, or
    /// else the endpoint's URI.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use grpc_compio::client::Endpoint;
    /// use grpc_compio::metrics::{MetricDescriptor, MetricsRecorder};
    ///
    /// struct Log;
    ///
    /// impl MetricsRecorder for Log {
    ///     fn add_counter(&self, m: &MetricDescriptor, v: u64, labels: &[&str], _: &[&str]) {
    ///         println!("{} {labels:?} += {v}", m.name);
    ///     }
    ///     fn record_histogram(&self, m: &MetricDescriptor, v: f64, labels: &[&str], _: &[&str]) {
    ///         println!("{} {labels:?}: {v}", m.name);
    ///     }
    ///     fn record_gauge(&self, m: &MetricDescriptor, v: i64, labels: &[&str], _: &[&str]) {
    ///         println!("{} {labels:?} = {v}", m.name);
    ///     }
    /// }
    ///
    /// let endpoint = Endpoint::from_static("http://[::1]:50051")
    ///     .metrics_recorder(Arc::new(Log))
    ///     .metrics_target("dns:///[::1]:50051");
    /// ```
    pub fn metrics_recorder(mut self, recorder: std::sync::Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = Some(RecorderSetting(recorder));
        self
    }

    /// The `grpc.target` the channel's policies record their metrics with
    /// (see [`metrics_recorder`](Self::metrics_recorder)): the channel's
    /// target, as `dns:///example.com:443` or `xds:///service`.
    pub fn metrics_target(mut self, target: impl Into<String>) -> Self {
        self.metrics_target = Some(std::sync::Arc::from(target.into()));
        self
    }

    /// What the channel's policies and subchannels record into: the
    /// endpoint's recorder and the globally registered ones enabled for the
    /// channel, with `target` (the channel's) unless a metrics target was
    /// set.
    pub(crate) fn metrics_scope(&self, target: &str) -> MetricsScope {
        let own = self
            .metrics_recorder
            .as_ref()
            .map(|RecorderSetting(recorder)| recorder.clone());
        let authority = match self.authority_value() {
            Some(authority) => authority.as_str(),
            None => self.uri().authority().map_or("", |a| a.as_str()), // coverage: unreachable (every endpoint has an authority value)
        };
        let target = self.metrics_target.as_deref().unwrap_or(target);
        MetricsScope::for_channel(own, target, authority)
    }
}
