use std::fmt;
use std::rc::Rc;

use super::registry::LbConfig;
use super::{Attributes, EndpointId, EndpointPicker, EndpointState, SubchannelState, fixed_picker};
use crate::Status;
use crate::client::__internal::ResolvedEndpoint;

/// An ORCA load report for one endpoint: the numbers policies use.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct LoadReport {
    /// `cpu_utilization`.
    pub cpu_utilization: f64,
    /// `mem_utilization`.
    pub mem_utilization: f64,
    /// `utilization`: named utilizations, as `(name, value)`.
    pub utilization: Rc<[(Box<str>, f64)]>,
    /// `named_metrics`: other named metrics, as `(name, value)`.
    pub named_metrics: Rc<[(Box<str>, f64)]>,
    /// `application_utilization`, used instead of the CPU's when above 0.
    pub application_utilization: f64,
    /// `rps_fractional`: queries per second.
    pub qps: f64,
    /// `eps`: errors per second.
    pub eps: f64,
}

/// A new endpoint list, or a resolver error, with the policy's config and
/// the resolver's attributes. Build one with [`Update::new`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Update {
    /// The endpoints, or why resolution failed. An id appears once per
    /// path: one subchannel may be at several paths (two xDS clusters with
    /// one backend address, #135), never twice at one. On an error a policy
    /// keeps using the endpoints it has.
    pub endpoints: Result<Vec<EndpointState>, Status>,
    /// The policy's config. Its [`LbConfig::name`] is the policy's own: a
    /// parent builds a new child when a child's policy changes.
    pub config: Rc<dyn LbConfig>,
    /// What the resolver says for the policy rather than for one endpoint,
    /// such as the [`GrpclbBalancers`](super::GrpclbBalancers) of gRFC A26.
    /// A parent passes them to its children unchanged. After a resolver
    /// error, the last ones the resolver gave.
    pub attributes: Attributes,
}

impl Update {
    /// An update with these endpoints and config, and no attributes.
    pub fn new(endpoints: Result<Vec<EndpointState>, Status>, config: Rc<dyn LbConfig>) -> Self {
        Update {
            endpoints,
            config,
            attributes: Attributes::new(),
        }
    }

    /// With these resolver attributes, which replace any it had.
    pub fn with_attributes(mut self, attributes: Attributes) -> Self {
        self.attributes = attributes;
        self
    }
}

/// What a policy asks of its driver.
///
/// Make one with [`Output::default`]: fields may be added.
#[derive(Default)]
#[non_exhaustive]
pub struct Output {
    /// Endpoints to connect, if idle, in order.
    pub connect: Vec<EndpointId>,
    /// Endpoints whose connection attempts in flight to stop: see
    /// [`cancel`](Self::cancel).
    pub cancel: Vec<EndpointId>,
    /// The state and picker to publish; a later one replaces an earlier.
    pub state: Option<PickerUpdate>,
    /// Ask the resolver to look again.
    pub request_resolution: bool,
    /// Endpoints of the policy's own, beyond the resolver's: see
    /// [`own_endpoints`](Self::own_endpoints).
    pub own_endpoints: Option<Vec<ResolvedEndpoint>>,
}

impl Output {
    /// Asks to connect endpoint `id`, if it is idle.
    pub fn connect(&mut self, id: EndpointId) {
        self.connect.push(id);
    }

    /// Asks to stop endpoint `id`'s connection attempt in flight, if it has
    /// one: the endpoint goes back to idle (or keeps a connection that is
    /// already up). For a policy that no longer needs it, as gRPC C++'s
    /// pick_first lets go of the endpoints it didn't select once one
    /// connects (gRFC A61). A later [`connect`](Self::connect) dials again.
    pub fn cancel(&mut self, id: EndpointId) {
        self.cancel.push(id);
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

    /// Asks the channel for subchannels to `endpoints`, which replace those
    /// asked for before (an empty list lets them go), as gRPC C++'s
    /// `CreateSubchannel` lets a policy connect to addresses it learns
    /// itself (grpclb's backends). The channel makes a subchannel for each,
    /// sharing one with a resolver endpoint of the same addresses, and
    /// calls [`update`](super::LoadBalancer::update) again with the
    /// resolver's last endpoints and an [`OwnEndpoints`](super::OwnEndpoints)
    /// attribute that names them, in this order. Their state changes come
    /// through [`endpoint_state`](super::LoadBalancer::endpoint_state).
    ///
    /// Only the channel's top policy is heard (through its graceful
    /// switch): other parents don't pass the request on. Ask only when the
    /// list changes; the same addresses again are ignored.
    pub fn own_endpoints(&mut self, endpoints: Vec<ResolvedEndpoint>) {
        self.own_endpoints = Some(endpoints);
    }

    /// Moves a child's connect and cancel requests into `self`, and its resolution
    /// request too unless `ignore_resolution`. Returns the child's new
    /// state, if it published one.
    pub fn absorb(&mut self, child: &mut Output, ignore_resolution: bool) -> Option<PickerUpdate> {
        self.connect.append(&mut child.connect);
        self.cancel.append(&mut child.cancel);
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
