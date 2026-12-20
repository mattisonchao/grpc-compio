use std::net::SocketAddr;
use std::rc::Rc;

use super::EndpointId;
use super::attributes::Attributes;
use crate::Status;

/// An endpoint from the resolver, as a policy sees it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EndpointState {
    /// The channel's name for it.
    pub id: EndpointId,
    /// Its addresses. Its subchannel tries them in this order, but with
    /// their families interleaved, racing them with Happy Eyeballs (gRFC
    /// A61): the next starts when one has run 250 ms. Empty for the
    /// endpoints of `Channel::balance_list`, which connect by URI.
    pub addresses: Rc<[SocketAddr]>,
    /// What ring_hash and random_subsetting hash it by: the resolver's hash
    /// key for it, or else its first address as `ip:port`.
    pub hash_key: Rc<str>,
    /// Its weight from the resolver (xDS locality weight times endpoint
    /// weight); 1 when the resolver gives none. ring_hash uses it.
    pub weight: u32,
    /// The hierarchical path from the resolver: `priority` and
    /// `weighted_target` give each child the endpoints whose path starts
    /// with the child's name, with that name removed.
    pub path: Vec<Rc<str>>,
    /// What else the resolver says about it, by type (for example its
    /// [`Locality`](super::Locality)).
    pub attributes: Attributes,
}

impl EndpointState {
    /// An endpoint of weight 1 with no addresses, path or attributes.
    pub fn new(id: EndpointId, hash_key: impl Into<Rc<str>>) -> Self {
        EndpointState {
            id,
            addresses: Rc::new([]),
            hash_key: hash_key.into(),
            weight: 1,
            path: Vec::new(),
            attributes: Attributes::default(),
        }
    }
}

/// The state of an endpoint's subchannel, or of a policy: gRPC's
/// connectivity states as a load-balancing policy sees them. Unlike a
/// channel's [`ConnectivityState`](crate::ConnectivityState), a failure
/// carries the status failed picks get, and there is no `Shutdown`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum SubchannelState {
    /// Not connected; connects when asked.
    Idle,
    /// Connecting.
    Connecting,
    /// Connected: takes calls.
    Ready,
    /// Failing, with the status failed picks get.
    TransientFailure(Status),
}

impl SubchannelState {
    /// Whether it is [`SubchannelState::Ready`].
    pub fn is_ready(&self) -> bool {
        matches!(self, SubchannelState::Ready)
    }

    /// Whether it is [`SubchannelState::TransientFailure`].
    pub fn is_failure(&self) -> bool {
        matches!(self, SubchannelState::TransientFailure(_))
    }
}
