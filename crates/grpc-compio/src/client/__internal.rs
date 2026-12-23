//! **Hidden and unstable.** The layer for crates that add resolvers,
//! load-balancing policies and per-call config selectors to grpc-compio
//! (its xDS, RLS and grpclb crates). It may change in any release; nothing
//! here is covered by semver. Applications use
//! [`Channel::balance_with`](super::Channel::balance_with),
//! [`Resolver`](super::resolver::Resolver) and
//! [`Policy`](super::lb::Policy) instead.
//!
//! # Load-balancing policies
//!
//! # The model
//!
//! A balanced channel owns one subchannel per *endpoint* the resolver
//! returns, and gives each endpoint an [`EndpointId`] that stays the same
//! while the endpoint stays in the resolver's list. The channel's policy is a
//! tree of [`LoadBalancer`]s (for example `priority` over `weighted_target`
//! over `round_robin`). A policy never touches a subchannel: it reads the
//! state of endpoints and answers with *outputs*.
//!
//! Inputs, each a method of [`LoadBalancer`], all given the current time:
//!
//! - [`LoadBalancer::update`]: a new endpoint list (or a resolver error) and
//!   a parsed config ([`LbConfig`]) of the policy's own type.
//! - [`LoadBalancer::endpoint_state`]: an endpoint's subchannel changed
//!   state.
//! - [`LoadBalancer::load_report`]: an ORCA load report for an endpoint, as
//!   plain numbers ([`LoadReport`]), from call trailers.
//! - [`LoadBalancer::exit_idle`]: a call came while the policy is idle.
//! - [`LoadBalancer::timer`]: the deadline [`LoadBalancer::poll_timeout`]
//!   reported has passed.
//!
//! Outputs, pushed into an [`Output`] the driver drains after each input:
//!
//! - **connect requests** ([`Output::connect`]): start connecting the
//!   subchannel of an endpoint, if it is idle;
//! - **cancel requests** ([`Output::cancel`]): stop an endpoint's
//!   connection attempt in flight, as pick_first does for the others once one
//!   connects;
//! - a new **picker snapshot** with the policy's connectivity state
//!   ([`Output::publish`]), which the channel publishes for calls;
//! - a **re-resolution request** ([`Output::request_resolution`]).
//!
//! Call results flow back without going through the state machine: a pick
//! returns a [`CallTracker`] that the call finishes with its outcome. Policies
//! that need call counts (least_request, outlier_detection) read them from
//! the [`CallCounter`]s they put in the tracker.
//!
//! Calls pick from the latest snapshot ([`EndpointPicker::pick`]):
//!
//! - [`PickResult::Ready`]: send the call on that endpoint's subchannel and
//!   finish its [`CallTracker`] when the call ends;
//! - [`PickResult::Queue`]: wait for the next picker;
//! - [`PickResult::Connect`]: wait for the next picker, and have the driver
//!   connect that endpoint (ring_hash asks this from its picker);
//! - [`PickResult::ExitIdle`]: wait, and have the driver call `exit_idle`;
//! - [`PickResult::Fail`]: fail the call, unless it waits for ready.
//!
//! A pick sees the call's metadata and its request extensions
//! ([`PickArgs::extensions`]): whatever chose the call's config puts
//! per-call attributes there, such as a [`RequestHash`], an
//! [`OverrideHost`] or a cluster name of its own type.
//!
//! # EndpointState states
//!
//! Each subchannel reports `Idle`, `Connecting`, `Ready` and
//! `TransientFailure`, and goes back to `Idle` once the backoff after a
//! failure is over. Policies keep a failed endpoint in transient failure
//! until it is ready again ("sticky" failure, as gRPC's pick_first does), and
//! reconnect it when its backoff ends.
//!
//! # Writing a policy
//!
//! A policy is a [`PolicyBuilder`] (its name and config parser), an
//! [`LbConfig`] (the parsed config, which builds the policy) and the
//! [`LoadBalancer`] itself. Register the builder in a [`Registry`] and give
//! the registry to the channel
//! (a resolver's registry ([`WithRegistry`], or the resolver's own)); configs
//! then name it in `loadBalancingConfig`, and parents (priority,
//! weighted_target, ...) can run it as a child. A parent of its own runs
//! its children with [`ChildManager`] or [`GracefulSwitch`].
//!
//! ```
//! use std::any::Any;
//! use std::rc::Rc;
//! use std::time::Instant;
//!
//! use grpc_compio::Status;
//! use grpc_compio::client::__internal::{
//!     BuildContext, FieldErrors, SubchannelState, EndpointId, EndpointPicker, LbConfig, LoadBalancer,
//!     Output, PickArgs, PickResult, Picked, PolicyBuilder, Registry, Update,
//! };
//! use serde_json::{Map, Value};
//!
//! /// Every call goes to the first endpoint, once it is ready.
//! struct FirstOnly;
//!
//! #[derive(Debug)]
//! struct FirstOnlyConfig;
//!
//! impl PolicyBuilder for FirstOnly {
//!     fn name(&self) -> &'static str {
//!         "first_only"
//!     }
//!
//!     fn parse_config(
//!         &self,
//!         _config: &Map<String, Value>,
//!         _path: &str,
//!         _registry: &Registry,
//!         _errors: &mut FieldErrors,
//!     ) -> Option<Rc<dyn LbConfig>> {
//!         Some(Rc::new(FirstOnlyConfig))
//!     }
//! }
//!
//! impl LbConfig for FirstOnlyConfig {
//!     fn name(&self) -> &'static str {
//!         "first_only"
//!     }
//!
//!     fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
//!         Box::new(FirstOnlyPolicy { first: None })
//!     }
//!
//!     fn as_any(&self) -> &dyn Any {
//!         self
//!     }
//! }
//!
//! struct FirstOnlyPolicy {
//!     first: Option<EndpointId>,
//! }
//!
//! struct To(EndpointId);
//!
//! impl EndpointPicker for To {
//!     fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
//!         PickResult::Ready(Picked::new(self.0))
//!     }
//! }
//!
//! impl LoadBalancer for FirstOnlyPolicy {
//!     fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
//!         let first = update.endpoints?.first().map(|e| e.id);
//!         let Some(id) = first else {
//!             let status = Status::unavailable("no endpoints");
//!             out.publish_fixed(SubchannelState::TransientFailure(status.clone()));
//!             return Err(status);
//!         };
//!         self.first = Some(id);
//!         out.connect(id);
//!         out.publish_fixed(SubchannelState::Connecting);
//!         Ok(())
//!     }
//!
//!     fn endpoint_state(&mut self, id: EndpointId, state: &SubchannelState, _now: Instant, out: &mut Output) {
//!         if Some(id) != self.first {
//!             return;
//!         }
//!         match state {
//!             SubchannelState::Ready => out.publish(SubchannelState::Ready, Rc::new(To(id))),
//!             SubchannelState::Idle => out.connect(id),
//!             other => out.publish_fixed(other.clone()),
//!         }
//!     }
//!
//!     fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
//!         if let Some(id) = self.first {
//!             out.connect(id);
//!         }
//!     }
//! }
//!
//! let mut registry = Registry::default();
//! registry.register(FirstOnly);
//! let config = registry.parse_json(r#"[{"first_only": {}}]"#).unwrap();
//! assert_eq!(config.name(), "first_only");
//! ```

pub use super::balance::policies::{
    Attributes, BuildContext, CallCounter, CallEnd, CallTracker, ChildManager, EndpointId,
    EndpointLabels, EndpointPicker, EndpointState, GracefulSwitch, GrpclbBalancer, GrpclbBalancers,
    Hostname, LOCALITY_LABEL, LbConfig, LoadBalancer, Locality, Output, OverrideHost, OwnEndpoints,
    PickArgs, PickResult, Picked, PickerUpdate, PolicyBuilder, PolicyWaker, Registry, RequestHash,
    Update, config_of, fixed_picker, locality_label,
};
// The user-facing items policies use too, for one import path.
pub use super::config_selector::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
pub use super::lb::{LoadReport, SubchannelState};
pub use super::registry::{ResolverBuilder, TargetUri};
pub use super::resolver::update::{NameResolver, ResolvedEndpoint, ResolverUpdate, WithRegistry};
pub use super::service_config::FieldErrors;
