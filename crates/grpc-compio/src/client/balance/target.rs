use std::net::SocketAddr;
use std::rc::Rc;

/// What a subchannel connects to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Target {
    /// The addresses of a resolved endpoint, raced with Happy Eyeballs
    /// with the channel's template endpoint.
    Addresses(Rc<[SocketAddr]>),
    /// One of the endpoints of `Channel::balance_list`, by index.
    Endpoint(usize),
}

impl Target {
    /// What ring_hash and random_subsetting hash it by when the resolver
    /// gives no key: the first address as `ip:port`, or `endpoint-<index>`
    /// for a listed endpoint.
    pub(crate) fn hash_key(&self) -> String {
        match self {
            Target::Addresses(addresses) => addresses
                .first()
                .map(ToString::to_string)
                .unwrap_or_default(),
            Target::Endpoint(i) => format!("endpoint-{i}"),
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
        }
    }
}
