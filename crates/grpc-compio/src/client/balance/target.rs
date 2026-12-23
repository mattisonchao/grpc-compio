use std::fmt;
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::rc::Rc;

use crate::client::Endpoint;

/// What a subchannel connects to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Target {
    /// The addresses of a resolved endpoint, raced with Happy Eyeballs
    /// with the channel's template endpoint.
    Addresses(Rc<[SocketAddr]>),
    /// One of the endpoints of `Channel::balance_list`, by index.
    Endpoint(usize),
    /// An endpoint inserted through `Channel::balance_channel`.
    Given(GivenEndpoint),
}

/// An endpoint inserted through `Channel::balance_channel`, dialed with its
/// own settings. Each insert has its own id, so inserting a key again
/// replaces its subchannel.
/// One pointer wide, so that a [`Target`] stays small.
#[derive(Clone)]
pub(crate) struct GivenEndpoint(Rc<(u64, Endpoint)>);

impl GivenEndpoint {
    pub(crate) fn new(id: u64, endpoint: Endpoint) -> Self {
        GivenEndpoint(Rc::new((id, endpoint)))
    }

    /// Its insert's id.
    pub(crate) fn id(&self) -> u64 {
        self.0.0
    }

    pub(crate) fn endpoint(&self) -> &Endpoint {
        &self.0.1
    }
}

impl PartialEq for GivenEndpoint {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id()
    }
}

impl Eq for GivenEndpoint {}

impl Hash for GivenEndpoint {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id().hash(state);
    }
}

impl fmt::Debug for GivenEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GivenEndpoint")
            .field("id", &self.id())
            .field("uri", self.endpoint().uri())
            .finish()
    }
}

impl Target {
    /// What ring_hash and random_subsetting hash it by when the resolver
    /// gives no key: the first address as `ip:port`, `endpoint-<index>`
    /// for a listed endpoint, or the URI of an inserted one.
    pub(crate) fn hash_key(&self) -> String {
        match self {
            Target::Addresses(addresses) => addresses
                .first()
                .map(ToString::to_string)
                .unwrap_or_default(),
            Target::Endpoint(i) => format!("endpoint-{i}"),
            Target::Given(given) => given.endpoint().uri().to_string(), // coverage: unreachable (balance_channel balances with round_robin)
        }
    }

    /// What identifies the endpoint across resolver updates: its set of
    /// addresses, in any order (gRFC A61).
    pub(crate) fn identity(&self) -> Target {
        match self {
            Target::Addresses(addresses) => {
                let mut sorted = addresses.to_vec();
                sorted.sort_unstable();
                Target::Addresses(sorted.into())
            }
            Target::Endpoint(i) => Target::Endpoint(*i),
            Target::Given(given) => Target::Given(given.clone()),
        }
    }
}
