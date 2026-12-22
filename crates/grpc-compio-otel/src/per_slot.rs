//! Per-slot metrics of a per-slot server: [`OtelMetrics::per_slot`].

use grpc_compio::server::PerSlotStats;
use opentelemetry::KeyValue;
use opentelemetry::metrics::AsyncInstrument;

use crate::OtelMetrics;
use crate::attributes::SLOT;

impl OtelMetrics {
    /// Records what each slot of a per-slot server is doing, read from
    /// `stats` ([`PerSlotServer::stats`](grpc_compio::server::PerSlotServer::stats))
    /// whenever the meter collects, each with a `grpc.slot` attribute:
    ///
    /// | Metric | Kind | What |
    /// |---|---|---|
    /// | `grpc.server.slot.connections` | gauge | connections the slot serves |
    /// | `grpc.server.slot.calls_in_flight` | gauge | calls running on the slot |
    /// | `grpc.server.slot.routed_in` | counter | calls other slots handed to it |
    /// | `grpc.server.slot.routed_out` | counter | calls it handed to other slots |
    /// | `grpc.slot.info` | gauge, always 1 | `cpu`: the CPU the slot is pinned to; absent when unpinned |
    ///
    /// `grpc.slot.info` names each slot's CPU once, instead of a `cpu`
    /// attribute on every metric. In Prometheus these are
    /// `grpc_server_slot_*` and `grpc_slot_info{grpc_slot, cpu}`, and they
    /// keep their `grpc_slot` label in every scrape. Call it once per
    /// server.
    pub fn per_slot(&self, stats: PerSlotStats) -> &Self {
        let meter = &self.meter;
        let gauge = |name: &'static str,
                     description: &'static str,
                     unit: &'static str,
                     read: fn(&grpc_compio::server::SlotStats) -> u64| {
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
                       read: fn(&grpc_compio::server::SlotStats) -> u64| {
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
                    .u64_observable_gauge("grpc.slot.info")
                    .with_description("The CPU each slot of a per-slot server is pinned to.")
                    .with_callback(move |observer| {
                        for slot in stats.slots() {
                            let mut attributes = vec![slot_attribute(slot.slot)];
                            if let Some(cpu) = slot.cpu {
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
                "grpc.server.slot.connections",
                "The connections each slot serves.",
                "{connection}",
                |slot| slot.connections,
            ),
            gauge(
                "grpc.server.slot.calls_in_flight",
                "The calls running on each slot.",
                "{call}",
                |slot| slot.calls_in_flight,
            ),
            counter(
                "grpc.server.slot.routed_in",
                "The calls other slots handed to each slot.",
                |slot| slot.routed_in,
            ),
            counter(
                "grpc.server.slot.routed_out",
                "The calls each slot handed to other slots.",
                |slot| slot.routed_out,
            ),
            info,
        ];
        crate::metrics::hold(&self.held, instruments);
        self
    }
}

/// The `grpc.slot` attribute of `slot`.
pub(crate) fn slot_attribute(slot: grpc_compio::routing::SlotId) -> KeyValue {
    KeyValue::new(SLOT, i64::from(slot.get()))
}

/// Observes `read` of every slot in `stats`.
fn observe(
    stats: &PerSlotStats,
    observer: &dyn AsyncInstrument<u64>,
    read: fn(&grpc_compio::server::SlotStats) -> u64,
) {
    for slot in stats.slots() {
        observer.observe(read(&slot), &[slot_attribute(slot.slot)]);
    }
}
