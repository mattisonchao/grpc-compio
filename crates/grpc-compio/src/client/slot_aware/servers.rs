//! The servers a slot-aware channel knows, and its connections to each:
//! an ordinary one, and one steered to each slot calls went to.

use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use super::*;
use crate::client::Channel;
use crate::client::endpoint::Target;
use crate::client::redirect::{Follow, Following};
use crate::client::steering::SteerTo;

/// `endpoint`'s own server.
pub(super) const HOME: ServerId = 0;

/// The servers a channel knows, by [`ServerId`]: `endpoint`'s first, then
/// the seeds, then the servers redirects named.
pub(super) struct Servers {
    list: Vec<Server>,
    by_addr: HashMap<Authority, ServerId>,
    /// The seeds, `endpoint`'s server first.
    seeds: Vec<ServerId>,
}

/// One server, and the connections to it.
pub(super) struct Server {
    /// Its address, as seeds and redirects name it; `None` for an endpoint
    /// that names none (a Unix socket, say).
    addr: Option<Authority>,
    /// `:authority` its calls carry.
    authority: Option<Authority>,
    endpoint: Endpoint,
    /// The ordinary connection.
    base: Channel,
    /// The channels steered to each slot, made as calls for the slot come.
    /// Ordered by slot, so that what is done to each (shutting them down,
    /// dropping them) happens in the same order on every run (#176).
    steered: BTreeMap<SlotId, Steered>,
    /// Whether the server's connections can be steered at all.
    steerable: bool,
}

/// The connections steered to one server slot.
pub(super) struct Steered {
    pub(super) channel: Channel,
    /// What the last dial heard from the server.
    pub(super) to: SteerTo,
}

/// Whether connections to `endpoint` can be steered: to a network address,
/// over HTTP/2 or HTTP/3.
fn steerable(endpoint: &Endpoint) -> bool {
    // Over HTTP/3, the connection's first Initial names the slot instead
    // of `CONNECT slot-K`.
    matches!(endpoint.target(), Target::Tcp)
}

impl Server {
    fn new(
        id: ServerId,
        addr: Option<Authority>,
        endpoint: Endpoint,
        follow: Weak<dyn Follow>,
    ) -> Self {
        let base = endpoint.connect_lazy();
        base.follow_redirects(Following { follow, server: id });
        Server {
            authority: endpoint.authority_value().cloned(),
            addr,
            steerable: steerable(&endpoint),
            endpoint,
            base,
            steered: BTreeMap::new(),
        }
    }
}

impl Servers {
    pub(super) fn new(endpoint: &Endpoint, follow: Weak<dyn Follow>) -> Self {
        let addr = match endpoint.target() {
            Target::Tcp => endpoint.uri().authority().cloned(),
            _ => None,
        };
        let home = Server::new(HOME, addr.clone(), endpoint.clone(), follow);
        let mut by_addr = HashMap::new();
        if let Some(addr) = addr {
            by_addr.insert(addr, HOME);
        }
        Servers {
            list: vec![home],
            by_addr,
            seeds: vec![HOME],
        }
    }

    pub(super) fn len(&self) -> usize {
        self.list.len()
    }

    pub(super) fn seeds(&self) -> usize {
        self.seeds.len()
    }

    /// The steered slots over every server.
    pub(super) fn steered_slots(&self) -> usize {
        self.list.iter().map(|server| server.steered.len()).sum()
    }

    /// Adds the seed at `addr`.
    pub(super) fn add_seed(
        &mut self,
        endpoint: &Endpoint,
        addr: &Authority,
        follow: Weak<dyn Follow>,
    ) {
        if let Some(id) = self.at(endpoint, addr, follow)
            && !self.seeds.contains(&id)
        {
            self.seeds.push(id);
        }
    }

    /// The server at `addr`, added if it is new and there is room.
    pub(super) fn at(
        &mut self,
        endpoint: &Endpoint,
        addr: &Authority,
        follow: Weak<dyn Follow>,
    ) -> Option<ServerId> {
        if let Some(&id) = self.by_addr.get(addr) {
            return Some(id);
        }
        if self.list.len() >= MAX_SERVERS {
            tracing::debug!(%addr, "too many servers; the redirect is not followed");
            return None;
        }
        let at = endpoint.at(addr)?;
        let id = ServerId::try_from(self.list.len()).expect("at most MAX_SERVERS");
        self.list
            .push(Server::new(id, Some(addr.clone()), at, follow));
        self.by_addr.insert(addr.clone(), id);
        Some(id)
    }

    /// The seeds to try for a call, in order: starting at `preferred`, if
    /// it is one.
    pub(super) fn seeds_from(&self, preferred: ServerId) -> impl Iterator<Item = ServerId> {
        let first = self.seeds.iter().position(|&s| s == preferred).unwrap_or(0);
        let (earlier, rest) = self.seeds.split_at(first);
        rest.iter().chain(earlier).copied()
    }

    /// The seed after `server` in the seeds' order, if `server` is one.
    pub(super) fn next_seed(&self, server: ServerId) -> Option<ServerId> {
        let at = self.seeds.iter().position(|&s| s == server)?;
        Some(self.seeds[(at + 1) % self.seeds.len()])
    }

    /// Whether `server` is a seed.
    pub(super) fn is_seed(&self, server: ServerId) -> bool {
        self.seeds.contains(&server)
    }

    /// `server`'s ordinary connection.
    pub(super) fn base(&self, server: ServerId) -> Channel {
        self.list[server as usize].base.clone()
    }

    /// The `:authority` calls to `server` carry.
    pub(super) fn authority(&self, server: ServerId) -> Option<&Authority> {
        self.list[server as usize].authority.as_ref()
    }

    /// `server`'s address, if it has one.
    pub(super) fn addr(&self, server: ServerId) -> Option<&Authority> {
        self.list[server as usize].addr.as_ref()
    }

    /// The steered connection of `server` for a call whose key `slot` owns,
    /// as far as the channel knows (`None`: no key, or no hint yet), when
    /// one is ready; `None` sends the call on the ordinary connection.
    ///
    /// Without a ready one, the slot's steered channel is asked to connect,
    /// in the background: a steered channel goes idle 30 s after its last
    /// call, and is backed off after a failed dial, as any channel. A slot
    /// the server said it doesn't have is used no more; its idle channel
    /// dials again when a call for it comes, at most once per idle timeout,
    /// in case the server has grown.
    pub(super) fn connection(
        &mut self,
        server: ServerId,
        slot: Option<SlotId>,
        idle: Duration,
        follow: impl FnOnce() -> Weak<dyn Follow>,
    ) -> Option<(SlotId, Channel)> {
        let slot = slot?;
        let id = server;
        let server = &mut self.list[server as usize];
        if !server.steerable {
            return None;
        }
        let steered = &mut server.steered;
        if !steered.contains_key(&slot) && steered.len() >= MAX_STEERED_SLOTS {
            return None;
        }
        let endpoint = &server.endpoint;
        let steered = steered.entry(slot).or_insert_with(|| {
            let to = SteerTo::new(slot, idle);
            let endpoint = endpoint.clone().idle_timeout(idle).steer(to.clone());
            let channel = endpoint.connect_lazy();
            channel.follow_redirects(Following {
                follow: follow(),
                server: id,
            });
            Steered { channel, to }
        });
        if steered.channel.is_connected() {
            return steered
                .to
                .reaches()
                .then(|| (slot, steered.channel.clone()));
        }
        // Connects an idle channel; one dialing or backing off goes on.
        steered.channel.state(true);
        None
    }

    /// The steered connections to `slot` of `server`, if any.
    pub(super) fn steered(&self, server: ServerId, slot: SlotId) -> Option<&Steered> {
        self.list.get(server as usize)?.steered.get(&slot)
    }

    /// Shuts every connection down, server by server.
    pub(super) fn shutdown(&self) {
        for server in &self.list {
            server.base.shutdown();
            for steered in server.steered.values() {
                steered.channel.shutdown();
            }
        }
    }
}

impl Shared {
    /// What the channel's connections follow redirects through.
    pub(super) fn follow_handle(&self) -> Weak<dyn Follow> {
        self.me.clone()
    }

    /// When a call with `request` must end, by its own timeout and the
    /// endpoint's default.
    pub(super) fn deadline_of(&self, request: &Request<()>) -> Option<Instant> {
        self.servers.borrow().list[HOME as usize]
            .base
            .deadline_of(request)
    }

    /// See [`Servers::connection`].
    pub(super) fn connection(
        &self,
        server: ServerId,
        slot: Option<SlotId>,
    ) -> Option<(SlotId, Channel)> {
        let idle = self.steered_idle.get();
        self.servers
            .borrow_mut()
            .connection(server, slot, idle, || self.follow_handle())
    }

    /// `server` can't be reached: the keys placed on it go back to the
    /// seeds, and a seed is no longer tried first.
    pub(super) fn forget(&self, server: ServerId) {
        tracing::debug!(server, "a server is out of reach; forgetting its keys");
        self.ranges.borrow_mut().remove_server(server);
        if self.preferred.get() == server
            && let Some(next) = self.servers.borrow().next_seed(server)
        {
            self.preferred.set(next);
        }
    }

    /// `server` took a call: a seed that did is tried first from now on.
    pub(super) fn reached(&self, server: ServerId) {
        if self.servers.borrow().is_seed(server) {
            self.preferred.set(server);
        }
    }
}
