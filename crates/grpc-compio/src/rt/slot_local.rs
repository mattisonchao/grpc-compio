//! Per-slot statics: what a slot keeps for itself, whichever runtime runs
//! it.
//!
//! On compio a slot is a thread, so a per-slot static is a `thread_local!`.
//! compio-sim runs every simulated core on one thread, so there it is
//! compio-sim's `core_local!`. This is the one place that tells them apart;
//! library code uses [`slot_local!`] and [`TryWithLocal`] in both builds.

/// Declares per-slot statics: `thread_local!` on compio, compio-sim's
/// `core_local!` under `--cfg compio_sim`. Read them with `with`, or with
/// [`TryWithLocal::try_with_local`] where the slot may be shutting down (a
/// `Drop`).
macro_rules! slot_local {
    ($($(#[$attr:meta])* $vis:vis static $name:ident: $ty:ty = $init:expr;)*) => {
        #[cfg(not(compio_sim))]
        ::std::thread_local! {
            $($(#[$attr])* $vis static $name: $ty = $init;)*
        }
        #[cfg(compio_sim)]
        ::compio_sim::core_local! {
            $($(#[$attr])* $vis static $name: $ty = $init;)*
        }
    };
}
pub(crate) use slot_local;

/// Reads a per-slot static if it still exists: `None` while the thread's
/// statics are being destroyed (compio), never under compio-sim, whose
/// slot-local values live as long as the simulation.
pub(crate) trait TryWithLocal<T: 'static> {
    fn try_with_local<R>(&'static self, f: impl FnOnce(&T) -> R) -> Option<R>;
}

impl<T: 'static> TryWithLocal<T> for std::thread::LocalKey<T> {
    fn try_with_local<R>(&'static self, f: impl FnOnce(&T) -> R) -> Option<R> {
        self.try_with(f).ok()
    }
}

#[cfg(compio_sim)]
impl<T: 'static> TryWithLocal<T> for compio_sim::CoreLocal<T> {
    fn try_with_local<R>(&'static self, f: impl FnOnce(&T) -> R) -> Option<R> {
        Some(self.with(f))
    }
}
