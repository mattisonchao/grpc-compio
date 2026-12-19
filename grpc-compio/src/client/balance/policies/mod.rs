//! Load-balancing policies as sans-IO state machines, and the pickers they
//! publish.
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
//!   plain numbers ([`LoadReport`]), from trailers or an out-of-band stream.
//! - [`LoadBalancer::exit_idle`]: a call came while the policy is idle.
//! - [`LoadBalancer::timer`]: the deadline [`LoadBalancer::poll_timeout`]
//!   reported has passed.
//!
//! Outputs, pushed into an [`Output`] the driver drains after each input:
//!
//! - **connect requests** ([`Output::connect`]): start connecting the
//!   subchannel of an endpoint, if it is idle;
//! - a new **picker snapshot** with the policy's connectivity state
//!   ([`Output::state`]), which the channel publishes for calls;
//! - a **re-resolution request** ([`Output::request_resolution`]).
//!
//! Call results flow back without going through the state machine: a pick
//! returns a [`CallTracker`] that the call finishes with its outcome. Policies
//! that need call counts (least_request, outlier_detection) read them from
//! the [`CallCounter`]s they put in the tracker.
//!
//! # Driving a policy
//!
//! ```text
//! let config = Registry::default().select(&service_config)?;
//! let mut lb = config.build(seed);
//! let mut out = Output::default();
//! lb.update(Update { endpoints, config }, now, &mut out)?;
//! loop {
//!     for id in out.connect.drain(..) { connect subchannel `id` if idle }
//!     if let Some(state) = out.state.take() { publish state.picker }
//!     if take(&mut out.request_resolution) { ask the resolver }
//!     wait for: subchannel change -> lb.endpoint_state(..)
//!               load report       -> lb.load_report(..)
//!               idle pick         -> lb.exit_idle(..)
//!               lb.poll_timeout() -> lb.timer(now, ..)
//! }
//! ```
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
//! # Endpoint states
//!
//! Each subchannel reports `Idle`, `Connecting`, `Ready` and
//! `TransientFailure`, and goes back to `Idle` once the backoff after a
//! failure is over. Policies keep a failed endpoint in transient failure
//! until it is ready again ("sticky" failure, as gRPC's pick_first does), and
//! reconnect it when its backoff ends.

mod children;
// Building blocks with no registry name, as in gRPC: tested here, and used
// by the xDS cluster policies to come.
#[cfg_attr(not(test), allow(dead_code))]
mod endpoint_sharding;
mod endpoints;
mod graceful_switch;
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
mod xxhash;

#[cfg(test)]
mod testing;

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;
use std::time::Instant;

pub(crate) use self::graceful_switch::GracefulSwitch;
pub(crate) use self::registry::{LbConfig, PolicyBuilder, Registry};
use crate::Status;
use crate::metadata::MetadataMap;

/// Names an endpoint of one channel. The channel assigns it and keeps it
/// while the endpoint stays in the resolver's list.
pub(crate) type EndpointId = u64;

/// An endpoint from the resolver, as a policy sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Endpoint {
    /// The channel's name for it.
    pub(crate) id: EndpointId,
    /// What ring_hash hashes to place it on the ring: its first address as
    /// `ip:port`, or the resolver's hash key for it.
    pub(crate) hash_key: Rc<str>,
    /// Its weight from the resolver (xDS locality weight times endpoint
    /// weight); 1 when the resolver gives none. ring_hash uses it.
    pub(crate) weight: u32,
    /// The hierarchical path from the resolver: `priority` and
    /// `weighted_target` give each child the endpoints whose path starts
    /// with the child's name, with that name removed.
    pub(crate) path: Vec<Rc<str>>,
}

impl Endpoint {
    /// An endpoint of weight 1 with no path.
    pub(crate) fn new(id: EndpointId, hash_key: impl Into<Rc<str>>) -> Self {
        Endpoint {
            id,
            hash_key: hash_key.into(),
            weight: 1,
            path: Vec::new(),
        }
    }
}

/// The state of an endpoint's subchannel, or of a policy.
#[derive(Debug, Clone)]
pub(crate) enum Connectivity {
    /// Not connected; connects when asked.
    Idle,
    Connecting,
    Ready,
    /// Failing, with the status failed picks get.
    TransientFailure(Status),
}

impl Connectivity {
    pub(crate) fn is_ready(&self) -> bool {
        matches!(self, Connectivity::Ready)
    }

    #[cfg(test)]
    pub(crate) fn is_failure(&self) -> bool {
        matches!(self, Connectivity::TransientFailure(_))
    }
}

/// An ORCA load report for one endpoint, as plain numbers.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct LoadReport {
    /// `cpu_utilization`.
    pub(crate) cpu_utilization: f64,
    /// `application_utilization`, used instead of the CPU's when above 0.
    pub(crate) application_utilization: f64,
    /// `rps_fractional`: queries per second.
    pub(crate) qps: f64,
    /// `eps`: errors per second.
    pub(crate) eps: f64,
}

/// A new endpoint list, or a resolver error, with the policy's config.
#[derive(Debug, Clone)]
pub(crate) struct Update {
    /// The endpoints, without repeated ids, or why resolution failed. On an
    /// error a policy keeps using the endpoints it has.
    pub(crate) endpoints: Result<Vec<Endpoint>, Status>,
    /// The policy's config. Its [`LbConfig::name`] is the policy's own: a
    /// parent builds a new child when a child's policy changes.
    pub(crate) config: Rc<dyn LbConfig>,
}

/// A load-balancing policy: a state machine with no I/O and no clock.
///
/// See the [module docs](self) for the inputs, the outputs and how a driver
/// runs it. Every method may push outputs; a policy publishes a picker in
/// its first `update`.
pub(crate) trait LoadBalancer {
    /// A new endpoint list or resolver error, and config. Fails when the
    /// policy can't use them (no endpoints, a config of another policy): the
    /// resolver should then back off and try again.
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status>;

    /// The subchannel of endpoint `id` changed state. Unknown ids are
    /// ignored.
    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &Connectivity,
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

/// What a policy asks of its driver.
#[derive(Default)]
pub(crate) struct Output {
    /// Endpoints to connect, if idle, in order.
    pub(crate) connect: Vec<EndpointId>,
    /// The state and picker to publish; a later one replaces an earlier.
    pub(crate) state: Option<PickerUpdate>,
    /// Ask the resolver to look again.
    pub(crate) request_resolution: bool,
}

impl Output {
    pub(crate) fn connect(&mut self, id: EndpointId) {
        self.connect.push(id);
    }

    pub(crate) fn publish(&mut self, state: Connectivity, picker: Rc<dyn EndpointPicker>) {
        self.state = Some(PickerUpdate { state, picker });
    }

    pub(crate) fn request_resolution(&mut self) {
        self.request_resolution = true;
    }

    /// Moves a child's connect requests into `self`, and its resolution
    /// request too unless `ignore_resolution`. Returns the child's new
    /// state, if it published one.
    pub(crate) fn absorb(
        &mut self,
        child: &mut Output,
        ignore_resolution: bool,
    ) -> Option<PickerUpdate> {
        self.connect.append(&mut child.connect);
        if std::mem::take(&mut child.request_resolution) && !ignore_resolution {
            self.request_resolution = true;
        }
        child.state.take()
    }
}

/// A state and the picker calls use in it.
#[derive(Clone)]
pub(crate) struct PickerUpdate {
    pub(crate) state: Connectivity,
    pub(crate) picker: Rc<dyn EndpointPicker>,
}

impl fmt::Debug for PickerUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PickerUpdate")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// The call a picker picks for.
#[derive(Clone, Copy)]
pub(crate) struct PickArgs<'a> {
    pub(crate) metadata: &'a MetadataMap,
    /// The request hash for ring_hash, when the config selector (xDS)
    /// computed one.
    pub(crate) hash: Option<u64>,
}

/// A picker snapshot: chooses the endpoint of each call, on the call path.
///
/// It takes `&self`; a picker keeps what changes per pick (a rotation, a
/// scheduler) in cells of its own, never state of its policy.
pub(crate) trait EndpointPicker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult;

    /// The endpoints it picks among, when it takes any ready endpoint
    /// (round_robin, pick_first). A custom [`Picker`](super::Picker)
    /// chooses among these instead.
    fn ready(&self) -> Option<&[EndpointId]> {
        None
    }
}

/// What a pick decided.
#[derive(Debug)]
pub(crate) enum PickResult {
    /// Use this endpoint.
    Ready(Picked),
    /// Wait for the next picker.
    Queue,
    /// Wait for the next picker, and connect this endpoint if it is idle.
    Connect(EndpointId),
    /// Wait for the next picker, and call [`LoadBalancer::exit_idle`].
    ExitIdle,
    /// Fail the call, unless it waits for ready.
    Fail(Status),
}

/// The endpoint a call goes to, and what to tell when it ends.
#[derive(Debug)]
pub(crate) struct Picked {
    pub(crate) endpoint: EndpointId,
    pub(crate) tracker: CallTracker,
}

impl Picked {
    pub(crate) fn new(endpoint: EndpointId) -> Self {
        Picked {
            endpoint,
            tracker: CallTracker::default(),
        }
    }
}

/// Counts the calls of one endpoint for a policy: open calls, and finished
/// ones by outcome. Calls write it through their [`CallTracker`]; its policy
/// reads and resets it.
#[derive(Debug, Default)]
pub(crate) struct CallCounter {
    outstanding: Cell<u64>,
    succeeded: Cell<u64>,
    failed: Cell<u64>,
}

impl CallCounter {
    /// Calls started and not yet finished.
    pub(crate) fn outstanding(&self) -> u64 {
        self.outstanding.get()
    }

    /// The finished calls since the last call, as (succeeded, failed), and
    /// resets them.
    pub(crate) fn take_results(&self) -> (u64, u64) {
        (self.succeeded.take(), self.failed.take())
    }
}

/// Reports a call's end to the [`CallCounter`]s that track it. Dropping it
/// without [`finish`](Self::finish) ends the call with no outcome counted.
#[derive(Debug, Default)]
pub(crate) struct CallTracker {
    first: Option<Rc<CallCounter>>,
    more: Vec<Rc<CallCounter>>,
}

impl CallTracker {
    /// Counts the call as open on `counter` until it ends.
    pub(crate) fn track(&mut self, counter: Rc<CallCounter>) {
        counter.outstanding.set(counter.outstanding.get() + 1);
        if self.first.is_none() {
            self.first = Some(counter);
        } else {
            self.more.push(counter);
        }
    }

    /// The call ended; `succeeded` is whether its status was OK.
    pub(crate) fn finish(mut self, succeeded: bool) {
        for counter in self.first.take().into_iter().chain(self.more.drain(..)) {
            counter
                .outstanding
                .set(counter.outstanding.get().saturating_sub(1));
            let outcome = if succeeded {
                &counter.succeeded
            } else {
                &counter.failed
            };
            outcome.set(outcome.get() + 1);
        }
    }
}

impl Drop for CallTracker {
    fn drop(&mut self) {
        for counter in self.first.take().into_iter().chain(self.more.drain(..)) {
            counter
                .outstanding
                .set(counter.outstanding.get().saturating_sub(1));
        }
    }
}

/// A picker that always answers the same, for states with nothing to pick.
pub(crate) enum FixedPicker {
    Queue,
    ExitIdle,
    Fail(Status),
}

impl EndpointPicker for FixedPicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        match self {
            FixedPicker::Queue => PickResult::Queue,
            FixedPicker::ExitIdle => PickResult::ExitIdle,
            FixedPicker::Fail(status) => PickResult::Fail(status.clone()),
        }
    }
}

thread_local! {
    static EXIT_IDLE: Rc<dyn EndpointPicker> = Rc::new(FixedPicker::ExitIdle);
    static QUEUE: Rc<dyn EndpointPicker> = Rc::new(FixedPicker::Queue);
}

/// The picker for a state with no ready endpoint: idle exits idle,
/// connecting queues, failure fails. The idle and connecting ones are
/// shared, so a driver can tell an unchanged state by the picker.
pub(crate) fn fixed_picker(state: &Connectivity) -> Rc<dyn EndpointPicker> {
    match state {
        Connectivity::Idle => EXIT_IDLE.with(Rc::clone),
        Connectivity::Connecting | Connectivity::Ready => QUEUE.with(Rc::clone),
        Connectivity::TransientFailure(status) => Rc::new(FixedPicker::Fail(status.clone())),
    }
}

/// Publishes `state` with a [`fixed_picker`].
pub(crate) fn publish_fixed(state: Connectivity, out: &mut Output) {
    let picker = fixed_picker(&state);
    out.publish(state, picker);
}

/// The status of picks when there are no endpoints.
pub(crate) fn no_endpoints() -> Status {
    Status::unavailable("name resolver returned no addresses")
}

/// A small deterministic random generator (splitmix64), seeded by the
/// channel, so tests can replay picks.
#[derive(Debug, Clone)]
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Rng(seed)
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        mix(self.0)
    }

    /// Uniform in `0..n`; 0 when `n` is 0.
    pub(crate) fn below(&mut self, n: u64) -> u64 {
        ((u128::from(self.next_u64()) * u128::from(n)) >> 64) as u64
    }

    /// Uniform in `[0, 1)`.
    pub(crate) fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// [`Rng`] in a cell, for pickers.
#[derive(Debug)]
pub(crate) struct PickRng(Cell<u64>);

impl PickRng {
    pub(crate) fn new(seed: u64) -> Self {
        PickRng(Cell::new(seed))
    }

    pub(crate) fn next_u64(&self) -> u64 {
        let state = self.0.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        self.0.set(state);
        mix(state)
    }

    pub(crate) fn below(&self, n: u64) -> u64 {
        ((u128::from(self.next_u64()) * u128::from(n)) >> 64) as u64
    }
}

fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The earliest of two optional deadlines.
pub(crate) fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The config of a policy as its concrete type, or an error naming the
/// policy that got it.
pub(crate) fn config_of<T: Clone + 'static>(
    config: &dyn LbConfig,
    policy: &str,
) -> Result<T, Status> {
    config
        .as_any()
        .downcast_ref::<T>()
        .cloned()
        .ok_or_else(|| Status::internal(format!("{policy} got a config for {}", config.name())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_counts_outstanding_and_outcomes() {
        let a = Rc::new(CallCounter::default());
        let b = Rc::new(CallCounter::default());
        let mut t1 = CallTracker::default();
        t1.track(a.clone());
        t1.track(b.clone());
        let mut t2 = CallTracker::default();
        t2.track(a.clone());
        assert_eq!(a.outstanding(), 2);
        assert_eq!(b.outstanding(), 1);
        t1.finish(true);
        assert_eq!(a.outstanding(), 1);
        assert_eq!(b.outstanding(), 0);
        t2.finish(false);
        assert_eq!(a.take_results(), (1, 1));
        assert_eq!(a.take_results(), (0, 0));
        assert_eq!(b.take_results(), (1, 0));
    }

    #[test]
    fn dropped_tracker_closes_the_call_without_an_outcome() {
        let a = Rc::new(CallCounter::default());
        let mut t = CallTracker::default();
        t.track(a.clone());
        drop(t);
        assert_eq!(a.outstanding(), 0);
        assert_eq!(a.take_results(), (0, 0));
    }

    #[test]
    fn rng_is_deterministic_and_in_range() {
        let mut a = Rng::new(7);
        let mut b = Rng::new(7);
        for _ in 0..1000 {
            let x = a.below(10);
            assert_eq!(x, b.below(10));
            assert!(x < 10);
            let u = a.unit();
            b.unit();
            assert!((0.0..1.0).contains(&u));
        }
        assert_eq!(Rng::new(1).below(0), 0);
        let p = PickRng::new(7);
        let mut r = Rng::new(7);
        assert_eq!(p.next_u64(), r.next_u64());
    }
}
