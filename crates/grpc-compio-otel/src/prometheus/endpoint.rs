//! [`MetricsEndpoint`]: what an admin server serves.

use std::fmt;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{InstrumentKind, ManualReader, Pipeline, Temporality};

use super::text::{Selection, render};

/// The metrics and health an admin server serves: register its
/// [`reader`](Self::reader) on the OpenTelemetry SDK's meter provider, and
/// say when the application is ready with [`set_ready`](Self::set_ready).
/// Serve it with [`serve_metrics`](crate::serve_metrics), or render it in
/// an HTTP server of your own with [`render`](Self::render).
///
/// Cheap to clone; the clones share the metrics and the readiness.
///
/// ```no_run
/// use grpc_compio_otel::{MetricsEndpoint, serve_metrics};
/// use opentelemetry_sdk::metrics::SdkMeterProvider;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let endpoint = MetricsEndpoint::new();
/// let provider = SdkMeterProvider::builder()
///     .with_reader(endpoint.reader())
///     .build();
/// let admin = serve_metrics("127.0.0.1:9464".parse()?, endpoint.clone())?;
/// // ... start the servers, then:
/// endpoint.set_ready(true);
/// # drop((provider, admin));
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Default)]
pub struct MetricsEndpoint {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    reader: ManualReader,
    ready: AtomicBool,
}

impl fmt::Debug for MetricsEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsEndpoint")
            .field("ready", &self.is_ready())
            .finish_non_exhaustive()
    }
}

impl MetricsEndpoint {
    /// An endpoint with no metrics yet, not ready.
    pub fn new() -> Self {
        Self::default()
    }

    /// The reader to register on the meter provider
    /// (`SdkMeterProvider::builder().with_reader(endpoint.reader())`): the
    /// endpoint collects through it on each scrape. Register it on one
    /// provider only.
    pub fn reader(&self) -> MetricsReader {
        MetricsReader {
            inner: self.inner.clone(),
        }
    }

    /// Says whether the application is ready for traffic: `/ready` answers
    /// 200 when it is and 503 until then. Not ready at first.
    pub fn set_ready(&self, ready: bool) {
        // Read on the admin thread; nothing else depends on its order.
        self.inner.ready.store(ready, Ordering::Relaxed);
    }

    /// Whether the application said it is ready.
    pub fn is_ready(&self) -> bool {
        self.inner.ready.load(Ordering::Relaxed)
    }

    /// The metrics `query` selects, in the Prometheus text format (0.0.4),
    /// as `/metrics` serves them: nothing before the reader is registered
    /// on a meter provider.
    pub fn render(&self, query: &MetricsQuery) -> String {
        let mut metrics = ResourceMetrics::default();
        if let Err(error) = self.inner.reader.collect(&mut metrics) {
            tracing::debug!(%error, "no metrics to serve");
            return String::new();
        }
        render(
            &metrics,
            &Selection {
                names: &query.names,
                per_core: query.per_core,
            },
        )
    }
}

/// What a scrape asks for: `/metrics?name[]=a&name[]=b&per_core=true`.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct MetricsQuery {
    pub(super) names: Vec<String>,
    pub(super) per_core: bool,
}

impl MetricsQuery {
    /// Every metric, summed over cores.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only the metric families with these Prometheus names (such as
    /// `grpc_server_call_duration_seconds`); every one when none are
    /// given.
    pub fn names<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.names = names.into_iter().map(Into::into).collect();
        self
    }

    /// Keeps the `grpc_core` label on every series, one per core, instead
    /// of summing the series that differ only in it. The per-core metrics
    /// (`grpc_server_core_*`, `grpc_core_info`) keep it either way.
    pub fn per_core(mut self, per_core: bool) -> Self {
        self.per_core = per_core;
        self
    }

    /// The query of a request's query string (`name[]=..`, `per_core=..`);
    /// other parameters are ignored.
    pub(super) fn from_query_string(query: &str) -> Self {
        let mut out = Self::new();
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let (key, value) = (percent_decode(key), percent_decode(value));
            match key.as_str() {
                "name[]" | "name" => out.names.push(value),
                "per_core" => out.per_core = matches!(value.as_str(), "true" | "1"),
                _ => {}
            }
        }
        out
    }
}

/// `text` with `%XX` escapes and `+` decoded; a bad escape stays as it is.
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                let hex = text
                    .get(index + 1..index + 3)
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok());
                match hex {
                    Some(byte) => {
                        out.push(byte);
                        index += 3;
                        continue;
                    }
                    None => out.push(b'%'),
                }
            }
            b'+' => out.push(b' '),
            byte => out.push(byte),
        }
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The OpenTelemetry SDK reader of a [`MetricsEndpoint`], from
/// [`MetricsEndpoint::reader`]: give it to
/// `SdkMeterProvider::builder().with_reader`.
pub struct MetricsReader {
    inner: Arc<Inner>,
}

impl fmt::Debug for MetricsReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsReader").finish_non_exhaustive()
    }
}

impl MetricReader for MetricsReader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.inner.reader.register_pipeline(pipeline);
    }

    fn collect(&self, rm: &mut ResourceMetrics) -> OTelSdkResult {
        self.inner.reader.collect(rm)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.reader.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.reader.shutdown_with_timeout(timeout)
    }

    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.inner.reader.temporality(kind)
    }
}
