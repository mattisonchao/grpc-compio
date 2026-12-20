use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use grpc_compio::metrics::{MetricsRecorder, MetricsScope};

use super::metrics::RecorderSetting;
use super::{Inner, XdsClient, node_pb};
use crate::bootstrap::Bootstrap;
use crate::resource::DecodeContext;
use crate::resource::experiments::Experiments;

/// Settings for an [`XdsClient`].
#[derive(Debug, Clone)]
pub struct XdsClientBuilder {
    pub(super) bootstrap: Bootstrap,
    pub(super) does_not_exist_timeout: Duration,
    pub(super) initial_backoff: Duration,
    pub(super) metrics: Option<RecorderSetting>,
    /// The C++ experiment guards, when set instead of read from the
    /// environment (tests).
    pub(super) experiments: Option<Experiments>,
}

impl XdsClientBuilder {
    /// How long a subscribed resource may go unanswered before watchers are
    /// told it does not exist. Defaults to
    /// [`DEFAULT_DOES_NOT_EXIST_TIMEOUT`](super::DEFAULT_DOES_NOT_EXIST_TIMEOUT).
    pub fn does_not_exist_timeout(mut self, timeout: Duration) -> Self {
        self.does_not_exist_timeout = timeout;
        self
    }

    /// The first reconnect delay after a stream fails without a response.
    /// Defaults to one second; it grows by 1.6 per failure, up to two
    /// minutes.
    pub fn initial_reconnect_backoff(mut self, backoff: Duration) -> Self {
        self.initial_backoff = backoff;
        self
    }

    /// Records gRFC A78's xDS client metrics into `recorder`
    /// (`grpc.xds_client.connected`, `server_failure`,
    /// `resource_updates_valid`, `resource_updates_invalid` and the
    /// `resources` gauge; see [`grpc_compio::metrics`]), with `grpc.target`
    /// set to `target`: the channel target the client serves, as
    /// `xds:///service`, or `#server` for an xDS-enabled server's client.
    ///
    /// The client of each core records its own view: gauges report the
    /// latest value of any core, which agree as long as the cores watch the
    /// same resources.
    pub fn metrics_recorder(
        mut self,
        recorder: Arc<dyn MetricsRecorder>,
        target: impl Into<String>,
    ) -> Self {
        self.metrics = Some(RecorderSetting {
            recorder,
            target: Arc::from(target.into()),
        });
        self
    }

    /// Sets the C++ experiment guards instead of reading the environment.
    #[cfg(test)]
    pub(crate) fn experiments(mut self, experiments: Experiments) -> Self {
        self.experiments = Some(experiments);
        self
    }

    /// Builds the client. No connection is made until the first watch.
    pub fn build(self) -> XdsClient {
        let metrics = match &self.metrics {
            Some(m) => MetricsScope::new(m.recorder.clone(), &m.target),
            None => MetricsScope::disabled(),
        };
        XdsClient {
            inner: Rc::new(Inner {
                metrics,
                node: node_pb(&self.bootstrap.node),
                decode: DecodeContext {
                    certificate_providers: self
                        .bootstrap
                        .certificate_providers
                        .keys()
                        .cloned()
                        .collect(),
                    trusted_xds_server: false,
                    experiments: self.experiments.unwrap_or_else(Experiments::from_env),
                    ignore_sni: !crate::env::enabled(crate::env::XDS_SNI, true),
                    // Not read from the bootstrap until a feature uses side
                    // channels (gRFC A102, as gRPC C++).
                    allowed_grpc_services: Default::default(),
                },
                bootstrap: self.bootstrap,
                does_not_exist_timeout: self.does_not_exist_timeout,
                initial_backoff: self.initial_backoff,
                servers: RefCell::new(BTreeMap::new()),
                next_watcher: Cell::new(1),
            }),
        }
    }
}
