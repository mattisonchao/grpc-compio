//! The channels one server, on one slot, forwards calls on: one per target
//! server, and, per slot a target names, one steered to that slot.

use std::cell::RefCell;
use std::collections::HashMap;

use http::uri::{Authority, Scheme};

use crate::Status;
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

/// The channels a call to one target may go on.
pub(crate) struct Channels {
    /// The scheme of the target's endpoint.
    pub(crate) scheme: Scheme,
    /// The channel steered to the target slot, when one is ready.
    pub(crate) steered: Option<Channel>,
    /// The target's ordinary channel.
    pub(crate) base: Channel,
}

impl Pool {
    /// The channels for a call to `target`, made with `endpoint` (or plain
    /// `http://` to its address) the first time. `Unavailable` when the
    /// target's address makes no endpoint.
    pub(crate) fn channels(
        &self,
        target: &RemoteTarget,
        endpoint: Option<&EndpointFn>,
    ) -> Result<Channels, Status> {
        let mut targets = self.targets.borrow_mut();
        let addr = target.addr();
        if !targets.contains_key(addr) {
            targets.insert(addr.clone(), Target::new(addr, endpoint)?);
        }
        let known = targets
            .get_mut(addr)
            .expect("the target was just inserted if it was missing");
        let steered = target.slot().and_then(|slot| known.steered(slot));
        Ok(Channels {
            scheme: known.scheme.clone(),
            steered,
            base: known.base.clone(),
        })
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
    fn new(addr: &Authority, endpoint: Option<&EndpointFn>) -> Result<Self, Status> {
        let endpoint = match endpoint {
            Some(make) => make(addr),
            None => Endpoint::from_shared(format!("http://{addr}")).map_err(|error| {
                Status::unavailable(format!("can't forward the call to {addr}: {error}"))
            })?,
        };
        let scheme = match endpoint.uri().scheme() {
            Some(scheme) => scheme.clone(),
            None if endpoint.is_tls() => Scheme::HTTPS,
            None => Scheme::HTTP,
        };
        Ok(Target {
            base: endpoint.connect_lazy(),
            endpoint,
            scheme,
            steered: HashMap::new(),
        })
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
