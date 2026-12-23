//! A stand-in for [`HistogramCollector`] in docs built without the
//! `prometheus` feature (docs.rs, `--cfg docsrs`), which can't build the
//! real one: it needs the patched OpenTelemetry SDK.

#[doc = include_str!("collector.md")]
///
/// *This is a stand-in, for the docs: with the `prometheus` feature, the
/// type also implements `prometheus::core::Collector`.*
#[derive(Debug)]
pub struct HistogramCollector {
    _not_built: (),
}

impl HistogramCollector {
    /// A collector of every nanometer histogram in the process.
    pub fn new() -> Self {
        HistogramCollector { _not_built: () }
    }
}

impl Default for HistogramCollector {
    fn default() -> Self {
        HistogramCollector::new()
    }
}
