use super::*;
use crate::server::bridge::Attached;
use crate::server::lanes::{Key, Receivers};

impl SlotRouting {
    /// Hands a call to `owner`, found by [`route`](Self::route). Ready
    /// when the call has ended there.
    pub(crate) fn hand_off<S: ServerStream + Send>(
        &self,
        head: Parts,
        stream: S,
        content_type: &HeaderValue,
        deadline: Option<Instant>,
        owner: Owner,
    ) -> Ended {
        let slot = self
            .slot
            .as_ref()
            .expect("an owner elsewhere is found only on a slot");
        let (ended, call_ended) = ended();
        let parcel = Parcel(Some(Moving {
            head,
            stream: Box::new(stream),
            content_type: content_type.clone(),
            deadline,
            key: owner.key,
            steered: owner.steered,
            origin: slot.id(),
            lane: self.lane(),
            handoffs: 0,
            crossing: Crossing::No,
            ended: call_ended,
            span: tracing::Span::current(),
        }));
        forward(slot, owner.slot, parcel);
        ended
    }

    /// A call handed to this slot, or handed back to it: runs it here, or
    /// sends it on (back to the slot that accepted it when this slot no
    /// longer owns its key, or to the new owner when this is the accepting
    /// slot), or asks the placement first.
    pub(crate) fn receive(&self, mut parcel: Parcel) -> Arrival {
        let Some(moving) = parcel.0.as_ref() else {
            return Arrival::Gone;
        };
        // A call that just crossed a bridge is routed here as a new one.
        if moving.crossing == Crossing::Arriving {
            return self.arrive_across(parcel);
        }
        // coverage: unreachable (the servers on one lane of a group share one config, so a handed call never meets a slot without `route_by`)
        let Some(route) = &self.route else {
            // Nothing here says who owns the key: run it.
            let hint = self.slot.as_ref().map(Slot::id);
            return match parcel.0.take() {
                Some(moving) => run(moving, hint),
                None => Arrival::Gone,
            };
        };
        let key = moving.key;
        match route.placement.lookup(key) {
            Lookup::Slot(owner) => self.settle(parcel, Some(owner)),
            Lookup::Here => self.settle(parcel, None), // coverage: unreachable (the servers on one lane of a group share one config, so their lookups agree)
            Lookup::Miss => {
                let steered = moving.steered;
                let answer = route.placement.resolve(key);
                Arrival::Resolve(
                    parcel,
                    Resolve {
                        key,
                        steered,
                        answer,
                    },
                )
            }
        }
    }

    /// As [`receive`](Self::receive), once the placement resolved the key.
    pub(crate) async fn receive_resolved(&self, parcel: Parcel, resolve: Resolve) -> Arrival {
        let deadline = parcel.0.as_ref().and_then(|moving| moving.deadline);
        let (_, _, owner) = resolve.answer(deadline).await;
        self.settle(parcel, owner)
    }

    /// Runs a handed call here, or sends it on, now that this slot's view
    /// of its owner is `owner` (`None`: no slot owns it).
    pub(super) fn settle(&self, mut parcel: Parcel, owner: Option<SlotId>) -> Arrival {
        let Some(slot) = &self.slot else {
            return match parcel.0.take() {
                Some(moving) => Arrival::Run(moving, None), // coverage: unreachable (the servers on one lane of a group share one config, so their lookups agree)
                None => Arrival::Gone,
            };
        };
        let me = slot.id();
        let Some(moving) = parcel.0.as_ref() else {
            return Arrival::Gone;
        };
        let (origin, steered) = (moving.origin, moving.steered);
        let hint = match owner {
            Some(owner) if owner != me => {
                if origin != me {
                    // A stale view sent the call here: give it back, unread,
                    // to the slot that accepted it, to look the owner up
                    // again.
                    send(slot, origin, parcel);
                } else {
                    forward(slot, owner, parcel);
                }
                return Arrival::Gone;
            }
            Some(owner) => hint(owner, steered),
            // The accepting slot's placement named this slot; back on the
            // accepting slot itself, nothing named an owner.
            None if origin != me => hint(me, steered), // coverage: unreachable (the servers on one lane of a group share one config, so their lookups agree)
            None => None, // coverage: unreachable (the servers on one lane of a group share one config, so their lookups agree)
        };
        match parcel.0.take() {
            Some(moving) => run(moving, hint),
            None => Arrival::Gone, // coverage: unreachable (the servers on one lane of a group share one config, so their lookups agree)
        }
    }

    /// Starts taking the calls handed to this slot on this server's lane, by
    /// `receiver`, until the returned value is dropped; `None` for a server
    /// without a slot. Fails if its bridge has two other ends.
    pub(crate) fn serve(
        &self,
        receiver: impl Fn(Parcel) + 'static,
    ) -> Result<Option<Serving>, Error> {
        let Some(slot) = &self.slot else {
            return Ok(None);
        };
        let key = (slot.set_id(), slot.id());
        let receiver: Receiver = Rc::new(receiver);
        RECEIVERS.with(|r| r.insert(key, self.lane, receiver.clone()));
        let mut serving = Serving {
            slot: slot.clone(),
            lane: self.lane,
            receiver,
            bridge: None,
        };
        // Calls cross the bridge to this slot once it takes them.
        if let Some(bridge) = &self.bridge {
            serving.bridge = Some(bridge.attach(slot, self.lane)?);
        }
        Ok(Some(serving))
    }
}

/// Takes the calls handed to one slot on one lane.
pub(super) type Receiver = Rc<dyn Fn(Parcel)>;

thread_local! {
    /// The servers on this thread that take handed-off calls, by set, slot
    /// and lane. On compio-sim every slot lives on one thread.
    static RECEIVERS: Receivers<Receiver> = Receivers::new();
}

/// A server taking handed-off calls for its slot and lane, until dropped.
pub(crate) struct Serving {
    slot: Slot,
    lane: Lane,
    receiver: Receiver,
    /// This slot attached to its end of the server's bridge, if it has one:
    /// detached first, so no call crosses to a slot that is stopping.
    bridge: Option<Attached>,
}

impl Drop for Serving {
    fn drop(&mut self) {
        drop(self.bridge.take());
        let key = (self.slot.set_id(), self.slot.id());
        let _ = RECEIVERS.try_with(|r| {
            r.remove(key, self.lane, |current| {
                Rc::ptr_eq(current, &self.receiver)
            });
        });
    }
}

/// Drains a slot's inbox on this thread, from the slot's start to its end,
/// whether or not a server is up. Dropped, it closes the inbox at once, so
/// work sent to the slot then fails at once.
pub(crate) struct InboxHold {
    slot: Slot,
    _task: rt::JoinHandle<()>,
}

impl InboxHold {
    pub(crate) fn new(slot: &Slot) -> Self {
        InboxHold {
            slot: slot.clone(),
            _task: rt::spawn(slot.clone().run_inbox()),
        }
    }
}

impl Drop for InboxHold {
    fn drop(&mut self) {
        self.slot.close_inbox();
    }
}

/// Hands `parcel`, on the slot that accepted it, to its owner `to`, unless
/// it was handed on too often already.
pub(super) fn forward(slot: &Slot, to: SlotId, mut parcel: Parcel) {
    let Some(moving) = parcel.0.as_mut() else {
        return;
    };
    if to.get() >= slot.count() {
        parcel.refuse(Status::internal(format!(
            "the placement named slot {to}, but there are {} slots",
            slot.count()
        )));
        return;
    }
    if moving.handoffs >= MAX_HANDOFFS {
        parcel.refuse(Status::unavailable(
            "the owner of the call's route key kept moving",
        ));
        return;
    }
    moving.handoffs += 1;
    send(slot, to, parcel);
}

/// Hands `parcel` from `slot` to slot `to` of its set, counting it out of
/// one and into the other. If that slot has ended, the job (and so the
/// parcel) is dropped, which answers the call with `Unavailable`.
pub(super) fn send(slot: &Slot, to: SlotId, parcel: Parcel) {
    let Some(to) = slot.sibling(to) else {
        return; // coverage: unreachable (`forward` checked it, and an accepting slot is one of the set)
    };
    slot.counters().routed_out();
    let there = to.clone();
    let _ = to.send(move || {
        there.counters().routed_in();
        arrive((there.set_id(), there.id()), parcel);
    });
}

/// Runs on the slot of `key`: gives `parcel` to its server on the lane it
/// arrived on.
pub(super) fn arrive(key: Key, parcel: Parcel) {
    let Some(moving) = parcel.0.as_ref() else {
        return;
    };
    let receiver = RECEIVERS.with(|r| r.pick(key, moving.lane, "a handed-off call"));
    match receiver {
        Some(receiver) => receiver(parcel),
        // No server takes calls for this slot and lane here: dropping the
        // parcel answers `Unavailable`.
        None => drop(parcel),
    }
}

/// Runs `moving` here, its response naming `hint` as the owner slot, unless
/// it crossed a bridge: such a call names no slot, since none of the slots
/// at this end is one the client can reach on the port it called.
pub(super) fn run(moving: Moving, hint: Option<SlotId>) -> Arrival {
    let hint = hint.filter(|_| moving.crossing == Crossing::No);
    Arrival::Run(moving, hint)
}
