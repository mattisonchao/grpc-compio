//! Load balancing: policies that choose which servers to connect to, and
//! pickers that choose the connection each call takes.
//!
//! A policy is a state machine on one core. The balanced channel feeds it
//! address lists from the resolver and state changes of its subchannels
//! (one lazily dialed connection per address), and it answers through a
//! [`Controller`]: create, connect and remove subchannels, publish the state
//! calls see, and ask the resolver to look again.

mod pick_first;
mod policies;
mod round_robin;
#[cfg(test)]
mod testing;

use std::cell::Cell;
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;

use http::Uri;

use self::pick_first::PickFirst;
use self::round_robin::RoundRobin;
use super::PickAttributes;
use super::subchannel::SubchannelHandle;
use crate::metadata::MetadataMap;
use crate::{Status, rt};

/// What a subchannel connects to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Target {
    /// An address from a resolver, dialed with the channel's template
    /// endpoint.
    Address(SocketAddr),
    /// One of the endpoints of `Channel::balance_list`, by index.
    Endpoint(usize),
}

/// Names a subchannel of one balanced channel.
pub(crate) type SubchannelId = u64;

/// The connectivity state of a subchannel, as gRPC's.
#[derive(Debug, Clone)]
pub(crate) enum SubchannelState {
    /// Not connected; connects when asked.
    Idle,
    Connecting,
    Ready,
    /// The last dial failed. It goes back to `Idle` once its backoff is over.
    TransientFailure(Status),
}

/// The state a policy publishes, which decides what calls do.
#[derive(Debug, Clone)]
pub(crate) enum LbState {
    /// Calls wait, and the first one makes the policy connect.
    Idle,
    /// Calls wait.
    Connecting,
    /// Calls go to one of these subchannels, chosen by the picker.
    Ready(Vec<SubchannelId>),
    /// Calls fail with this status, unless they wait for ready.
    TransientFailure(Status),
}

/// What a policy can do.
pub(crate) trait Controller {
    /// Creates an idle subchannel for `target`.
    fn new_subchannel(&mut self, target: &Target) -> SubchannelId;
    /// Removes a subchannel. Its updates stop.
    fn remove_subchannel(&mut self, id: SubchannelId);
    /// Starts connecting an idle subchannel.
    fn connect(&mut self, id: SubchannelId);
    /// Publishes the state calls see.
    fn update_state(&mut self, state: LbState);
    /// Asks the resolver to look again.
    fn request_resolution(&mut self);
}

/// A load-balancing policy.
pub(crate) trait LbPolicy {
    /// A new address list, or a resolver error. Fails when the policy can't
    /// use it.
    fn resolver_update(
        &mut self,
        update: Result<Vec<Target>, Status>,
        ctl: &mut dyn Controller,
    ) -> Result<(), Status>;

    /// A subchannel changed state.
    fn subchannel_update(
        &mut self,
        id: SubchannelId,
        state: &SubchannelState,
        ctl: &mut dyn Controller,
    );

    /// A call came while idle: connect.
    fn exit_idle(&mut self, ctl: &mut dyn Controller);
}

/// The status of calls when the resolver found no address.
pub(crate) fn no_addresses() -> Status {
    Status::unavailable("name resolver returned no addresses")
}

/// `targets` without repeats, in their first order.
fn dedup(targets: Vec<Target>) -> Vec<Target> {
    let mut out: Vec<Target> = Vec::with_capacity(targets.len());
    for target in targets {
        if !out.contains(&target) {
            out.push(target);
        }
    }
    out
}

/// How a balanced channel spreads calls across the addresses it resolves.
#[derive(Clone, Default)]
#[non_exhaustive]
pub enum Policy {
    /// gRPC's default: one connection, to the first address that works,
    /// moving on to the next when it fails. Every call takes it.
    #[default]
    PickFirst,
    /// A connection to every address; calls take the ready ones in turn.
    /// Connections that fail back off and leave the rotation until they
    /// connect again.
    RoundRobin,
    /// A connection to every address, as `RoundRobin`, with a custom
    /// [`Picker`] choosing among the ready ones.
    Custom(Rc<dyn Picker>),
}

impl Policy {
    /// Connects to every address, as `RoundRobin`, and lets `picker` choose
    /// the connection of each call.
    pub fn custom(picker: impl Picker) -> Self {
        Policy::Custom(Rc::new(picker))
    }

    /// A new instance of the policy, and its picker.
    /// Whether the policy checks the health of its addresses (gRFC A17):
    /// every policy but `pick_first`.
    pub(crate) fn checks_health(&self) -> bool {
        !matches!(self, Policy::PickFirst)
    }

    pub(crate) fn build(&self) -> (Box<dyn LbPolicy>, Rc<dyn Picker>) {
        match self {
            Policy::PickFirst => (Box::new(PickFirst::default()), Rc::new(InTurn::default())),
            Policy::RoundRobin => (Box::new(RoundRobin::default()), Rc::new(InTurn::default())),
            Policy::Custom(picker) => (Box::new(RoundRobin::default()), picker.clone()),
        }
    }
}

impl fmt::Debug for Policy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Policy::PickFirst => f.write_str("PickFirst"),
            Policy::RoundRobin => f.write_str("RoundRobin"),
            Policy::Custom(_) => f.write_str("Custom(..)"),
        }
    }
}

/// Chooses the connection of each call among the ready ones, for
/// [`Policy::custom`].
///
/// It runs on the call path of one core, so it takes `&self`: keep any
/// state in a `Cell`.
///
/// ```
/// use grpc_compio::client::{Backend, PickInfo, Picker, Policy};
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

/// The call a [`Picker`] picks a backend for.
#[derive(Debug)]
pub struct PickInfo<'a> {
    path: &'a str,
    metadata: &'a MetadataMap,
    attributes: Option<&'a PickAttributes>,
    request_hash: Option<u64>,
}

impl<'a> PickInfo<'a> {
    /// The call's pick, with what its [`CallConfig`](crate::client::CallConfig)
    /// gives the picker.
    pub(crate) fn with_config(
        path: &'a str,
        metadata: &'a MetadataMap,
        attributes: &'a PickAttributes,
        request_hash: Option<u64>,
    ) -> Self {
        PickInfo {
            path,
            metadata,
            attributes: Some(attributes),
            request_hash,
        }
    }

    /// The values the call's [`ConfigSelector`](crate::client::ConfigSelector)
    /// or its filters set for the picker, if any.
    pub fn attributes(&self) -> Option<&'a PickAttributes> {
        self.attributes.filter(|a| !a.is_empty())
    }

    /// The hash of the request, for hash-based policies, if the call's
    /// config has one.
    pub fn request_hash(&self) -> Option<u64> {
        self.request_hash
    }

    /// The method: `/package.Service/Method`.
    pub fn path(&self) -> &'a str {
        self.path
    }

    /// The call's metadata.
    pub fn metadata(&self) -> &'a MetadataMap {
        self.metadata
    }
}

/// A ready connection a [`Picker`] can choose.
#[derive(Clone)]
pub struct Backend {
    uri: Uri,
    address: Option<SocketAddr>,
    pub(crate) subchannel: Rc<SubchannelHandle>,
}

impl Backend {
    pub(crate) fn new(
        uri: Uri,
        address: Option<SocketAddr>,
        subchannel: Rc<SubchannelHandle>,
    ) -> Self {
        Backend {
            uri,
            address,
            subchannel,
        }
    }

    /// The URI of the endpoint the connection was made with. Backends from
    /// one resolver share it.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// The address the resolver found for this backend, if it came from a
    /// resolver.
    pub fn address(&self) -> Option<SocketAddr> {
        self.address
    }
}

impl fmt::Debug for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backend")
            .field("uri", &self.uri)
            .field("address", &self.address)
            .finish()
    }
}

/// Takes the ready backends in turn, from a random first one, as gRPC's
/// round_robin does.
#[derive(Default)]
struct InTurn {
    next: Cell<Option<usize>>,
}

impl Picker for InTurn {
    fn pick(&self, _call: &PickInfo<'_>, ready: &[Backend]) -> usize {
        let i = self
            .next
            .get()
            .unwrap_or_else(|| (rt::random_u64() % ready.len().max(1) as u64) as usize);
        self.next.set(Some(i.wrapping_add(1)));
        i % ready.len().max(1)
    }
}
