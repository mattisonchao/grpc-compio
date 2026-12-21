//! Per-core metrics of a per-core server: [`OtelMetrics::per_core`].

use grpc_compio::server::PerCoreStats;
use opentelemetry::KeyValue;
use opentelemetry::metrics::AsyncInstrument;

use crate::OtelMetrics;
use crate::attributes::CORE;

impl OtelMetrics {
    /// Records what each core of a per-core server is doing, read from
    /// `stats` ([`PerCoreServer::stats`](grpc_compio::server::PerCoreServer::stats))
    /// whenever the meter collects, each with a `grpc.core` attribute:
    ///
    /// | Metric | Kind | What |
    /// |---|---|---|
    /// | `grpc.server.core.connections` | gauge | connections the core serves |
    /// | `grpc.server.core.calls_in_flight` | gauge | calls running on the core |
    /// | `grpc.server.core.routed_in` | counter | calls other cores handed to it |
    /// | `grpc.server.core.routed_out` | counter | calls it handed to other cores |
    /// | `grpc.core.info` | gauge, always 1 | `cpu`: the CPU the core is pinned to; absent when unpinned |
    ///
    /// `grpc.core.info` names each core's CPU once, instead of a `cpu`
    /// attribute on every metric. In Prometheus these are
    /// `grpc_server_core_*` and `grpc_core_info{grpc_core, cpu}`, and they
    /// keep their `grpc_core` label in every scrape. Call it once per
    /// server.
    pub fn per_core(&self, stats: PerCoreStats) -> &Self {
        let meter = &self.meter;
        let gauge = |name: &'static str,
                     description: &'static str,
                     unit: &'static str,
                     read: fn(&grpc_compio::server::CoreStats) -> u64| {
            let stats = stats.clone();
            Box::new(
                meter
                    .u64_observable_gauge(name)
                    .with_description(description)
                    .with_unit(unit)
                    .with_callback(move |observer| observe(&stats, observer, read))
                    .build(),
            ) as Box<dyn std::any::Any + Send + Sync>
        };
        let counter = |name: &'static str,
                       description: &'static str,
                       read: fn(&grpc_compio::server::CoreStats) -> u64| {
            let stats = stats.clone();
            Box::new(
                meter
                    .u64_observable_counter(name)
                    .with_description(description)
                    .with_unit("{call}")
                    .with_callback(move |observer| observe(&stats, observer, read))
                    .build(),
            ) as Box<dyn std::any::Any + Send + Sync>
        };
        let info = {
            let stats = stats.clone();
            Box::new(
                meter
                    .u64_observable_gauge("grpc.core.info")
                    .with_description("The CPU each core of a per-core server is pinned to.")
                    .with_callback(move |observer| {
                        for core in stats.cores() {
                            let mut attributes = vec![core_attribute(core.core)];
                            if let Some(cpu) = core.cpu {
                                attributes.push(KeyValue::new("cpu", cpu.to_string()));
                            }
                            observer.observe(1, &attributes);
                        }
                    })
                    .build(),
            ) as Box<dyn std::any::Any + Send + Sync>
        };
        let instruments = [
            gauge(
                "grpc.server.core.connections",
                "The connections each core serves.",
                "{connection}",
                |core| core.connections,
            ),
            gauge(
                "grpc.server.core.calls_in_flight",
                "The calls running on each core.",
                "{call}",
                |core| core.calls_in_flight,
            ),
            counter(
                "grpc.server.core.routed_in",
                "The calls other cores handed to each core.",
                |core| core.routed_in,
            ),
            counter(
                "grpc.server.core.routed_out",
                "The calls each core handed to other cores.",
                |core| core.routed_out,
            ),
            info,
        ];
        crate::metrics::hold(&self.held, instruments);
        self
    }
}

/// The `grpc.core` attribute of `core`.
pub(crate) fn core_attribute(core: grpc_compio::routing::CoreId) -> KeyValue {
    KeyValue::new(CORE, i64::from(core.get()))
}

/// Observes `read` of every core in `stats`.
fn observe(
    stats: &PerCoreStats,
    observer: &dyn AsyncInstrument<u64>,
    read: fn(&grpc_compio::server::CoreStats) -> u64,
) {
    for core in stats.cores() {
        observer.observe(read(&core), &[core_attribute(core.core)]);
    }
}
