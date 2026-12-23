//! The load-balancing policy API. Its documentation is on [`crate::client::lb`].

mod attributes;
mod children;
mod context;
#[cfg(test)]
mod edges_tests;
// Built only by tests since the policy API went internal (0.13).
#[cfg_attr(not(test), allow(dead_code))]
mod endpoint_sharding;
mod endpoints;
mod graceful_switch;
mod labels;
#[cfg_attr(not(test), allow(dead_code))]
mod lazy;
mod least_request;
pub(crate) mod orca;
mod outlier_detection;
mod pick_first;
mod priority;
mod random_subsetting;
mod registry;
mod ring_hash;
mod round_robin;
mod weighted_round_robin;
mod weighted_target;
mod wrr_locality;
mod xxhash;

mod call_tracker;
mod config;
mod deadline;
mod endpoint_state;
mod fixed_picker;
mod pick;
mod rng;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
mod update;

use std::time::Instant;

pub use self::attributes::{
    Attributes, GrpclbBalancer, GrpclbBalancers, Hostname, Locality, OverrideHost, OwnEndpoints,
    RequestHash, locality_label,
};
pub use self::call_tracker::{CallCounter, CallEnd, CallTracker};
pub use self::children::ChildManager;
pub use self::config::config_of;
pub use self::context::{BuildContext, PolicyWaker};
pub(crate) use self::deadline::earliest;
#[cfg(test)]
pub(crate) use self::endpoint_sharding::EndpointShardingConfig;
pub use self::endpoint_state::{EndpointState, SubchannelState};
pub use self::fixed_picker::fixed_picker;
pub(crate) use self::fixed_picker::{FixedPicker, no_endpoints, publish_fixed};
pub use self::graceful_switch::GracefulSwitch;
pub(crate) use self::labels::OptionalLabels;
pub use self::labels::{EndpointLabels, LOCALITY_LABEL};
#[cfg(test)]
pub(crate) use self::lazy::LazyConfig;
pub use self::pick::{PickArgs, PickResult, Picked};
pub use self::registry::{LbConfig, PolicyBuilder, Registry};
pub(crate) use self::rng::{PickRng, Rng};
pub use self::update::{LoadReport, Output, PickerUpdate, Update};
use crate::Status;
pub use crate::client::service_config::FieldErrors;

/// Names an endpoint of one channel. The channel assigns it and keeps it
/// while the endpoint stays in the resolver's list.
pub type EndpointId = u64;

/// A load-balancing policy: a state machine with no I/O and no clock.
///
/// See the [module docs](crate::client::lb) for the inputs, the outputs and how a driver
/// runs it. Every method may push outputs; a policy publishes a picker in
/// its first `update`.
pub trait LoadBalancer {
    /// A new endpoint list or resolver error, and config. Fails when the
    /// policy can't use them (no endpoints, a config of another policy): the
    /// resolver should then back off and try again.
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status>;

    /// The subchannel of endpoint `id` changed state. Unknown ids are
    /// ignored.
    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    );

    /// An ORCA load report for endpoint `id`.
    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        let _ = (id, report, now, out);
    }

    /// A call came while the policy was idle: start connecting.
    fn exit_idle(&mut self, now: Instant, out: &mut Output);

    /// The time [`poll_timeout`](Self::poll_timeout) gave has come.
    fn timer(&mut self, now: Instant, out: &mut Output) {
        let _ = (now, out);
    }

    /// When the policy next needs [`timer`](Self::timer), if it does.
    fn poll_timeout(&self) -> Option<Instant> {
        None
    }
}

/// A picker snapshot: chooses the endpoint of each call, on the call path.
///
/// It takes `&self`; a picker keeps what changes per pick (a rotation, a
/// scheduler) in cells of its own, never state of its policy.
pub trait EndpointPicker {
    /// Picks for `call`.
    fn pick(&self, call: &PickArgs<'_>) -> PickResult;

    /// The endpoints it picks among, when it takes any ready endpoint
    /// (round_robin, pick_first). A custom
    /// [`Picker`](crate::client::lb::Picker) chooses among these instead.
    fn ready(&self) -> Option<&[EndpointId]> {
        None
    }
}
