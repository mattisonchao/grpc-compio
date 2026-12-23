//! The channels one server, on one slot, forwards calls on: one per target
//! server, and, per slot a target names, one steered to that slot.

use std::cell::RefCell;
use std::collections::HashMap;

use http::uri::{Authority, Scheme};

use crate::client::{Channel, Endpoint, STEERED_IDLE, SteerTo};
use crate::routing::{RemoteTarget, SlotId};

/// Makes the endpoint a server forwards calls to the target at an address
/// on (`Server::forward_endpoint`).
pub(crate) type EndpointFn = dyn Fn(&Authority) -> Endpoint;

/// The most slots of one target a pool keeps steered channels to; calls for
/// others take the target's ordinary channel.
const MAX_STEERED_SLOTS: usize = 64;

/// The forwarding channels of one server on one slot, by target address.
/// Each opens its connection on the first call and closes it when idle, as
/// any channel does; dropped, the pool shuts them all down.
#[derive(Default)]
pub(crate) struct Pool {
    targets: RefCell<HashMap<Authority, Target>>,
}

/// One target server's channels.
struct Target {
    endpoint: Endpoint,
    scheme: Scheme,
    base: Channel,
    steered: HashMap<SlotId, Steered>,
}

struct Steered {
    channel: Channel,
    to: SteerTo,
}

/// The channel a call to one target goes on, and the scheme its calls
/// name.
pub(crate) struct Channels {
    pub(crate) scheme: Scheme,
    pub(crate) channel: Channel,
}

impl Pool {
    /// The channel for a call to `target`: the one steered to the slot it
    /// names, when that is ready, else its ordinary one. The target's
    /// channels are made with `endpoint` (or plain `http://` to its address)
    /// the first time.
    pub(crate) fn channel(&self, target: &RemoteTarget, endpoint: Option<&EndpointFn>) -> Channels {
        let mut targets = self.targets.borrow_mut();
        let addr = target.addr();
        let known = targets
            .entry(addr.clone())
            .or_insert_with(|| Target::new(addr, endpoint));
        let steered = target.slot().and_then(|slot| known.steered(slot));
        Channels {
            scheme: known.scheme.clone(),
            channel: steered.unwrap_or_else(|| known.base.clone()),
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        for target in self.targets.get_mut().values() {
            target.base.shutdown();
            for steered in target.steered.values() {
                steered.channel.shutdown();
            }
        }
    }
}

impl Target {
    fn new(addr: &Authority, endpoint: Option<&EndpointFn>) -> Self {
        let endpoint = match endpoint {
            Some(make) => make(addr),
            // An HTTP URI with an authority, and so a host, is a valid
            // endpoint.
            None => Endpoint::from_shared(format!("http://{addr}"))
                .expect("an http:// URI with an authority makes an endpoint"),
        };
        Target {
            base: endpoint.connect_lazy(),
            scheme: endpoint.call_scheme(),
            endpoint,
            steered: HashMap::new(),
        }
    }

    /// The channel steered to `slot`, when it is ready and reaches that
    /// slot. Without a ready one, it is asked to connect, in the
    /// background, and the call takes the ordinary channel meanwhile.
    fn steered(&mut self, slot: SlotId) -> Option<Channel> {
        if !self.steered.contains_key(&slot) && self.steered.len() >= MAX_STEERED_SLOTS {
            return None;
        }
        let endpoint = &self.endpoint;
        let steered = self.steered.entry(slot).or_insert_with(|| {
            let to = SteerTo::new(slot, STEERED_IDLE);
            let endpoint = endpoint
                .clone()
                .idle_timeout(STEERED_IDLE)
                .steer(to.clone());
            Steered {
                channel: endpoint.connect_lazy(),
                to,
            }
        });
        if steered.channel.is_connected() {
            return steered.to.reaches().then(|| steered.channel.clone());
        }
        // Connects an idle channel; one dialing or backing off goes on.
        steered.channel.state(true);
        None
    }
}

#[cfg(test)]
mod tests;
