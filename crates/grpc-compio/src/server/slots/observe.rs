//! [`SlotsObserver`]: told when a set of slots starts.

use crate::server::SlotsStats;

/// Told once when a set of slots starts, with a live view of what its slots
/// do: for metrics of the slots (grpc-compio-otel's `OtelSlots`), logs or
/// health checks. Set with [`Slots::observer`](super::Slots::observer) or
/// [`Slot::observer`](super::Slot::observer); several may be added, and
/// each is told in the order it was added.
///
/// [`on_start`](Self::on_start) runs on the thread that calls `serve`, once
/// the slots are planned and before their threads start:
///
/// - Slots that fail their plan (no slot, a bad name, a CPU list that
///   can't be met, nothing to run) tell no observer.
/// - Slots that fail after it (a server that can't bind, a closure that
///   returns an error) have told them already. The [`SlotsStats`] then
///   reads the stopped set: no connection and no call in flight, and the
///   counts it left. Nothing an observer holds needs undoing.
///
/// The [`SlotsStats`] stays readable after the slots stop, with the counts
/// they left.
///
/// ```
/// use grpc_compio::server::{SlotsObserver, SlotsStats};
///
/// struct LogStart;
///
/// impl SlotsObserver for LogStart {
///     fn on_start(&self, stats: SlotsStats) {
///         println!("{} starts {} slots", stats.name(), stats.slots().count());
///     }
/// }
/// ```
pub trait SlotsObserver: 'static {
    /// The slots of `stats` start.
    fn on_start(&self, stats: SlotsStats);
}
