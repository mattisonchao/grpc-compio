//! Load balancing: policies that choose which servers to connect to, and
//! pickers that choose the connection each call takes.
//!
//! The channel's owner keeps one subchannel per address it resolves, and
//! runs a policy over them: a sans-IO state machine (see [`policies`]) that
//! asks to connect subchannels and publishes a picker. Policies come from
//! gRPC service config (`loadBalancingConfig`), through a registry of every
//! policy grpc-compio has.

mod backend;
mod pick_info;
pub mod policies;
mod policy;
mod target;

/// Names a subchannel of one balanced channel. It is also the endpoint id
/// its policy knows it by.
pub(crate) type SubchannelId = u64;

pub use self::backend::Backend;
pub use self::pick_info::PickInfo;
pub(crate) use self::policies::SubchannelState;
pub use self::policy::{ConfiguredPolicy, Policy};
pub(crate) use self::target::{GivenEndpoint, Target};

/// Chooses the connection of each call among the ready ones, for
/// [`Policy::custom`].
///
/// It runs on the call path of one slot, so it takes `&self`: keep any
/// state in a `Cell`.
///
/// ```
/// use grpc_compio::client::lb::{Backend, PickInfo, Picker, Policy};
///
/// /// Calls with the same `x-shard` go to the same backend while the set of
/// /// ready backends stays the same.
/// struct ByShard;
///
/// impl Picker for ByShard {
///     fn pick(&self, call: &PickInfo<'_>, ready: &[Backend]) -> usize {
///         let shard = call
///             .metadata()
///             .get("x-shard")
///             .and_then(|v| v.to_str().ok())
///             .and_then(|s| s.parse::<usize>().ok())
///             .unwrap_or(0);
///         shard % ready.len()
///     }
/// }
///
/// let policy = Policy::custom(ByShard);
/// ```
pub trait Picker: 'static {
    /// Returns the index in `ready` (never empty) of the backend for this
    /// call. An index past the end wraps around.
    fn pick(&self, call: &PickInfo<'_>, ready: &[Backend]) -> usize;
}
