use std::fmt;
use std::rc::Rc;

use super::channel::ChannelShared;
use super::lb::Policy;
use super::observe::ClientObservers;
use super::{Channel, lb};
use crate::service::ClientLayers;

/// A balanced channel being set up: see [`Channel::balanced`].
#[must_use = "a channel is made by `build`"]
pub struct Balanced {
    pub(super) credentials: Option<Rc<crate::credentials::Binding>>,
    pub(super) observers: ClientObservers,
    pub(super) make: Box<dyn FnOnce(Policy, Rc<lb::Registry>) -> Rc<ChannelShared>>,
    pub(super) policy: Policy,
    pub(super) registry: Option<lb::Registry>,
}

impl Balanced {
    /// The channel's policy: what it uses unless its resolver's service
    /// config names another. [`Policy::PickFirst`] by default.
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }

    /// Where the policies of service configs from the resolver are found,
    /// with any a crate registered. [`lb::Registry::default`] by default.
    pub fn registry(mut self, registry: lb::Registry) -> Self {
        self.registry = Some(registry);
        self
    }

    /// The channel. Nothing happens until its first call.
    pub fn build(self) -> Channel {
        let registry = Rc::new(self.registry.unwrap_or_default());
        Channel {
            shared: (self.make)(self.policy, registry),
            credentials: self.credentials,
            layers: ClientLayers::default(),
            observers: self.observers,
        }
    }
}

impl fmt::Debug for Balanced {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Balanced")
            .field("policy", &self.policy)
            .field("registry", &self.registry)
            .finish_non_exhaustive()
    }
}
