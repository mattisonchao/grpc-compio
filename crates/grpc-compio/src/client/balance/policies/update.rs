use std::fmt;
use std::rc::Rc;

use super::registry::LbConfig;
use super::{EndpointId, EndpointPicker, EndpointState, SubchannelState, fixed_picker};
use crate::Status;

/// An ORCA load report for one endpoint, as plain numbers.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
#[non_exhaustive]
pub struct LoadReport {
    /// `cpu_utilization`.
    pub cpu_utilization: f64,
    /// `application_utilization`, used instead of the CPU's when above 0.
    pub application_utilization: f64,
    /// `rps_fractional`: queries per second.
    pub qps: f64,
    /// `eps`: errors per second.
    pub eps: f64,
}

/// A new endpoint list, or a resolver error, with the policy's config.
#[derive(Debug, Clone)]
pub struct Update {
    /// The endpoints, without repeated ids, or why resolution failed. On an
    /// error a policy keeps using the endpoints it has.
    pub endpoints: Result<Vec<EndpointState>, Status>,
    /// The policy's config. Its [`LbConfig::name`] is the policy's own: a
    /// parent builds a new child when a child's policy changes.
    pub config: Rc<dyn LbConfig>,
}

/// What a policy asks of its driver.
#[derive(Default)]
pub struct Output {
    /// Endpoints to connect, if idle, in order.
    pub connect: Vec<EndpointId>,
    /// The state and picker to publish; a later one replaces an earlier.
    pub state: Option<PickerUpdate>,
    /// Ask the resolver to look again.
    pub request_resolution: bool,
}

impl Output {
    /// Asks to connect endpoint `id`, if it is idle.
    pub fn connect(&mut self, id: EndpointId) {
        self.connect.push(id);
    }

    /// Publishes `state`, with the picker calls use in it.
    pub fn publish(&mut self, state: SubchannelState, picker: Rc<dyn EndpointPicker>) {
        self.state = Some(PickerUpdate { state, picker });
    }

    /// Publishes a state with no ready endpoint, with its [`fixed_picker`].
    pub fn publish_fixed(&mut self, state: SubchannelState) {
        let picker = fixed_picker(&state);
        self.publish(state, picker);
    }

    /// Asks the resolver to look again.
    pub fn request_resolution(&mut self) {
        self.request_resolution = true;
    }

    /// Moves a child's connect requests into `self`, and its resolution
    /// request too unless `ignore_resolution`. Returns the child's new
    /// state, if it published one.
    pub fn absorb(&mut self, child: &mut Output, ignore_resolution: bool) -> Option<PickerUpdate> {
        self.connect.append(&mut child.connect);
        if std::mem::take(&mut child.request_resolution) && !ignore_resolution {
            self.request_resolution = true;
        }
        child.state.take()
    }
}

/// A state and the picker calls use in it.
#[derive(Clone)]
pub struct PickerUpdate {
    /// The policy's state.
    pub state: SubchannelState,
    /// What calls pick with.
    pub picker: Rc<dyn EndpointPicker>,
}

impl fmt::Debug for PickerUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PickerUpdate")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}
