//! The channels one server, on one slot, forwards calls on: one per target
//! server, and, per slot a target names, one steered to that slot. A target
//! with no call for [`FORWARD_IDLE`] is dropped, its channels shut down, so
//! targets that come and go (servers restarted on new addresses) don't pile
//! up (#247).

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use http::uri::{Authority, Scheme};

use crate::client::{Channel, Endpoint, STEERED_IDLE, SteerTo};
use crate::routing::{RemoteTarget, SlotId};
use crate::rt;

/// Makes the endpoint a server forwards calls to the target at an address
/// on (`Server::forward_endpoint`).
pub(crate) type EndpointFn = dyn Fn(&Authority) -> Endpoint;

/// The most slots of one target a pool keeps steered channels to; calls for
/// others take the target's ordinary channel.
const MAX_STEERED_SLOTS: usize = 64;

/// How long a target with no call in flight keeps its channels.
pub(crate) const FORWARD_IDLE: Duration = Duration::from_secs(300);

/// The forwarding channels of one server on one slot, by target address.
/// Each opens its connection on the first call and closes it when idle, as
/// any channel does; dropped, the pool shuts them all down.
pub(crate) struct Pool {
    targets: RefCell<HashMap<Authority, Target>>,
    /// How long a target with no call in flight is kept.
    idle: Duration,
    /// When the pool next looks for idle targets.
    next_sweep: Cell<Option<Instant>>,
}

/// One target server's channels.
struct Target {
    endpoint: Endpoint,
    scheme: Scheme,
    base: Channel,
    steered: HashMap<SlotId, Steered>,
    /// Its calls in flight, and when the last one ended.
    usage: Rc<Usage>,
}

#[derive(Debug)]
struct Usage {
    in_flight: Cell<usize>,
    last: Cell<Instant>,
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
    /// Keeps the target, and its channels, while the call is in flight.
    pub(crate) held: Held,
}

/// One call in flight to a target; dropped as the call ends.
#[derive(Debug)]
pub(crate) struct Held(Rc<Usage>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.in_flight.set(self.0.in_flight.get() - 1);
        self.0.last.set(rt::now());
    }
}

impl Default for Pool {
    fn default() -> Self {
        Pool::with_idle(FORWARD_IDLE)
    }
}

impl Pool {
    /// A pool that drops a target after `idle` with no call in flight.
    pub(crate) fn with_idle(idle: Duration) -> Self {
        Pool {
            targets: RefCell::default(),
            idle,
            next_sweep: Cell::new(None),
        }
    }

    /// The channel for a call to `target`: the one steered to the slot it
    /// names, when that is ready, else its ordinary one. The target's
    /// channels are made with `endpoint` (or plain `http://` to its address)
    /// the first time.
    pub(crate) fn channel(&self, target: &RemoteTarget, endpoint: Option<&EndpointFn>) -> Channels {
        let now = rt::now();
        self.sweep(now);
        let mut targets = self.targets.borrow_mut();
        let addr = target.addr();
        let known = targets
            .entry(addr.clone())
            .or_insert_with(|| Target::new(addr, endpoint));
        let steered = target.slot().and_then(|slot| known.steered(slot));
        let usage = &known.usage;
        usage.in_flight.set(usage.in_flight.get() + 1);
        usage.last.set(now);
        Channels {
            scheme: known.scheme.clone(),
            channel: steered.unwrap_or_else(|| known.base.clone()),
            held: Held(usage.clone()),
        }
    }

    /// Drops the targets with no call in flight for the idle period, at
    /// most once a quarter of that period: a target that got a call within
    /// it, or has one in flight, stays.
    fn sweep(&self, now: Instant) {
        if self.next_sweep.get().is_some_and(|at| now < at) {
            return;
        }
        self.next_sweep.set(Some(now + self.idle / 4));
        let mut gone = Vec::new();
        self.targets.borrow_mut().retain(|_, target| {
            let usage = &target.usage;
            let keep = usage.in_flight.get() > 0 || now < usage.last.get() + self.idle;
            if !keep {
                gone.push(target.channels());
            }
            keep
        });
        // Shut down outside the borrow of the targets.
        for channels in gone {
            for channel in channels {
                channel.shutdown();
            }
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        for target in self.targets.get_mut().values() {
            for channel in target.channels() {
                channel.shutdown();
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
            usage: Rc::new(Usage {
                in_flight: Cell::new(0),
                last: Cell::new(rt::now()),
            }),
        }
    }

    /// Its channels, the ordinary one first.
    fn channels(&self) -> Vec<Channel> {
        let steered = self.steered.values().map(|s| s.channel.clone());
        std::iter::once(self.base.clone()).chain(steered).collect()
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
