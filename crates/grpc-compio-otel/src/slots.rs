//! [`OtelSlots`]: the metrics of sets of slots.

use std::any::Any;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use grpc_compio::server::{SlotStats, SlotsObserver, SlotsStats};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{AsyncInstrument, Meter, MeterProvider};

use crate::attributes::{self, SLOT, SLOTS};

/// Records what each slot of a set is doing, read whenever the meter
/// collects: set it on the slots with
/// [`Slots::observer`](grpc_compio::server::Slots::observer) (or
/// [`Slot::observer`](grpc_compio::server::Slot::observer)).
///
/// | Metric | Kind | Unit | What |
/// |---|---|---|---|
/// | `grpc.server.slot.connections` | gauge | `{connection}` | connections the slot serves |
/// | `grpc.server.slot.calls_in_flight` | gauge | `{call}` | calls running on the slot |
/// | `grpc.server.slot.routed_in` | counter | `{call}` | calls other slots handed to it |
/// | `grpc.server.slot.routed_out` | counter | `{call}` | calls it handed to other slots |
/// | `grpc.slot.info` | gauge, always 1 | | `cpu`: the CPU the slot is pinned to; absent when unpinned |
///
/// Each has `grpc.slots`, the set's name, and `grpc.slot`, the slot's
/// number, so two sets of one process (`data` and `control`) keep their
/// own series. `grpc.slot.info` names each slot's CPU once, instead of a
/// `cpu` attribute on every metric. In Prometheus these are
/// `grpc_server_slot_*` and `grpc_slot_info{grpc_slots, grpc_slot, cpu}`.
/// They are recorded in the plain meter of scope `grpc-compio`, so they
/// work with any SDK.
///
/// - **One registration per value.** An `OtelSlots` registers the five
///   metrics once, when its first set starts, and reports every set it is
///   given after that: clone one `OtelSlots` onto all the sets of a
///   process. A second `OtelSlots` on the same provider registers the
///   metrics again, with callbacks of its own that report only its own
///   sets: nothing is counted twice, as long as each set is given to one
///   of them only: don't give one set to two `OtelSlots`, whose callbacks
///   would both observe its series.
/// - **Registered for good.** The metrics stay registered as long as the
///   provider, whatever happens to the `OtelSlots` value, and report the
///   counts a set left after it stops.
/// - **Keep the provider alive for as long as you export.** When the app's
///   last `SdkMeterProvider` handle drops, the SDK shuts it down and these
///   series leave the exporter (a Prometheus registry keeps only
///   `HistogramCollector`'s histograms). The provider is cheap to clone:
///   keep one in `main`, or clone it into the `add_server` closures.
///
/// ```no_run
/// use grpc_compio::server::{Server, Slot, Slots};
/// use grpc_compio_otel::{OtelObserver, OtelSlots};
///
/// # fn run(service: impl Fn() -> grpc_compio::server::Router + Send + Sync + 'static) {
/// let provider = opentelemetry::global::meter_provider();
/// let slots = OtelSlots::new(&*provider);
/// let data = Slots::new("data", 4)
///     .observer(slots.clone())
///     .add_server(move |_slot| service())
///     .serve();
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct OtelSlots(Arc<Shared>);

/// What every clone of an [`OtelSlots`], and its callbacks, share.
#[derive(Debug)]
struct Shared {
    meter: Meter,
    /// The sets it was given.
    // Pushed once per set started, read at each collection, never on a
    // call's path: a lock is fine.
    #[allow(clippy::disallowed_types)]
    sets: Mutex<Vec<SlotsStats>>,
    /// The instruments, once registered: held so their callbacks stay
    /// registered with any SDK.
    instruments: OnceLock<Vec<Box<dyn Any + Send + Sync>>>,
}

impl OtelSlots {
    /// The slot metrics, in `provider`'s meter of scope `grpc-compio`.
    pub fn new<P: MeterProvider + ?Sized>(provider: &P) -> Self {
        OtelSlots(Arc::new(Shared {
            meter: attributes::meter(provider),
            sets: Mutex::default(),
            instruments: OnceLock::new(),
        }))
    }
}

impl SlotsObserver for OtelSlots {
    fn on_start(&self, stats: SlotsStats) {
        self.0
            .sets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(stats);
        self.0.instruments.get_or_init(|| register(&self.0));
    }
}

impl Shared {
    /// Calls `f` with each slot of every set, and its `grpc.slots` and
    /// `grpc.slot`.
    fn each(&self, mut f: impl FnMut(&SlotStats, &[KeyValue; 2])) {
        let sets = self.sets.lock().unwrap_or_else(PoisonError::into_inner);
        for set in sets.iter() {
            for slot in set.slots() {
                let attributes = [
                    KeyValue::new(SLOTS, set.name().to_owned()),
                    KeyValue::new(SLOT, i64::from(slot.slot.get())),
                ];
                f(&slot, &attributes);
            }
        }
    }
}

/// Registers the slot metrics of `shared`'s sets in its meter.
fn register(shared: &Arc<Shared>) -> Vec<Box<dyn Any + Send + Sync>> {
    let meter = &shared.meter;
    let gauge = |name: &'static str,
                 description: &'static str,
                 unit: &'static str,
                 read: fn(&SlotStats) -> u64| {
        let shared = shared.clone();
        Box::new(
            meter
                .u64_observable_gauge(name)
                .with_description(description)
                .with_unit(unit)
                .with_callback(move |observer| observe(&shared, observer, read))
                .build(),
        ) as Box<dyn Any + Send + Sync>
    };
    let counter = |name: &'static str, description: &'static str, read: fn(&SlotStats) -> u64| {
        let shared = shared.clone();
        Box::new(
            meter
                .u64_observable_counter(name)
                .with_description(description)
                .with_unit("{call}")
                .with_callback(move |observer| observe(&shared, observer, read))
                .build(),
        ) as Box<dyn Any + Send + Sync>
    };
    let info = {
        let shared = shared.clone();
        Box::new(
            meter
                .u64_observable_gauge("grpc.slot.info")
                .with_description("The CPU each slot of a set is pinned to.")
                .with_callback(move |observer| {
                    shared.each(|slot, labels| {
                        let mut attributes = labels.to_vec();
                        if let Some(cpu) = slot.cpu {
                            attributes.push(KeyValue::new("cpu", cpu.to_string()));
                        }
                        observer.observe(1, &attributes);
                    });
                })
                .build(),
        ) as Box<dyn Any + Send + Sync>
    };
    vec![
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
    ]
}

/// Observes `read` of every slot of `shared`'s sets.
fn observe(shared: &Shared, observer: &dyn AsyncInstrument<u64>, read: fn(&SlotStats) -> u64) {
    shared.each(|slot, labels| observer.observe(read(slot), labels));
}
