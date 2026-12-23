//! What hyper needs from grpc-compio's runtime, for every server built on
//! hyper: our streams as hyper's I/O, and `rt`'s timers as hyper's timer.
//! Nothing here knows about calls or adapters.

mod io;
mod timer;

pub(crate) use self::io::HyperIo;
pub(crate) use self::timer::RtTimer;
#[cfg(compio_sim)]
pub use self::timer::live_timers;
