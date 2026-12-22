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
            alone: slot.slot_group().single_lane(),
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

    /// Starts taking calls handed to this slot on this server's lane:
    /// claims the slot's lane, registers `receiver` for it, and drains the
    /// slot's inbox while any server serves the slot. Stops, and frees the
    /// lane for another server, when the returned value is dropped. Fails if
    /// another server serves as the slot on the same lane.
    pub(crate) fn serve(
        &self,
        receiver: impl Fn(Parcel) + 'static,
    ) -> Result<Option<Serving>, Error> {
        self.check_bridge()?;
        let Some(slot) = self.slot.as_ref() else {
            return Ok(None);
        };
        let lane = self.lane();
        let group = slot.slot_group();
        let claim = group.claim(slot.id(), lane).ok_or_else(|| {
            if group.served_elsewhere(slot.id()) {
                served_elsewhere(slot) // coverage: unreachable (race: check_settings refuses it first, unless another thread claims the slot in between)
            } else {
                slot_taken(slot, lane)
            }
        })?;
        let key = (group.id(), slot.id());
        let receiver: Receiver = Rc::new(receiver);
        RECEIVERS.with(|r| r.insert(key, lane, receiver.clone()));
        let inbox = InboxHold::new(slot);
        let mut serving = Serving {
            key,
            lane,
            receiver,
            bridge: None,
            _inbox: Some(inbox),
            _claim: claim,
        };
        // Calls cross the bridge to this slot once it takes them; a bridge
        // with two other ends fails the server, undoing the rest as
        // `serving` drops.
        if let Some(bridge) = &self.bridge {
            serving.bridge = Some(bridge.attach(group, lane, slot.id())?);
        }
        Ok(Some(serving))
    }
}

/// Takes the calls handed to one slot on one lane.
pub(super) type Receiver = Rc<dyn Fn(Parcel)>;

/// A slot's inbox drain on this thread, shared by its holders.
struct Drain {
    /// The [`InboxHold`]s alive.
    holders: usize,
    /// The task draining the inbox, if a server took it.
    task: Option<rt::JoinHandle<()>>,
}

thread_local! {
    /// The servers on this thread that take handed-off calls, by group,
    /// slot and lane. On compio-sim every slot lives on one thread.
    static RECEIVERS: Receivers<Receiver> = Receivers::new();
    /// The slots served on this thread, by group and slot, with their
    /// inbox drains.
    static DRAINS: RefCell<HashMap<Key, Drain>> = RefCell::new(HashMap::new());
}

/// A server taking handed-off calls for its slot and lane, until dropped.
pub(crate) struct Serving {
    pub(super) key: Key,
    pub(super) lane: Lane,
    pub(super) receiver: Receiver,
    /// This slot attached to its end of the server's bridge, if it has one:
    /// detached first, so no call crosses to a slot that is stopping.
    pub(super) bridge: Option<Attached>,
    /// Keeps the slot's inbox drained; and the group, and so its id, alive.
    pub(super) _inbox: Option<InboxHold>,
    /// Keeps other servers off the slot's lane; dropped last, after the
    /// receiver is gone.
    pub(super) _claim: SlotClaim,
}

impl Drop for Serving {
    fn drop(&mut self) {
        drop(self.bridge.take());
        let _ = RECEIVERS.try_with(|r| {
            r.remove(self.key, self.lane, |current| {
                Rc::ptr_eq(current, &self.receiver)
            });
        });
    }
}

/// Keeps a slot's inbox drained on this thread, until dropped: a server
/// holds it while it serves, and a slot of `Slots` from its start to its
/// end, so work for the slot runs whether or not a server is up.
pub(crate) struct InboxHold {
    group: SlotGroup,
    key: Key,
}

impl InboxHold {
    pub(crate) fn new(slot: &Slot) -> Self {
        let group = slot.slot_group();
        let key = (group.id(), slot.id());
        DRAINS.with(|drains| {
            let mut drains = drains.borrow_mut();
            // The first holder here opens the inbox (again, after its last
            // holder left and closed it) and drains it.
            let drain = drains.entry(key).or_insert_with(|| Drain {
                holders: 0,
                task: Some(rt::spawn(group.open_inbox(slot.id()).run())),
            });
            drain.holders += 1;
        });
        InboxHold {
            group: group.clone(),
            key,
        }
    }
}

impl Drop for InboxHold {
    fn drop(&mut self) {
        // The last holder here stops the drain and closes the inbox at
        // once, so a call handed to the slot then fails at once, rather than
        // waiting in the inbox until the cancelled task is dropped (which
        // compio-sim does later).
        let drained = DRAINS
            .try_with(|drains| {
                let mut drains = drains.borrow_mut();
                let drain = drains.get_mut(&self.key)?;
                drain.holders -= 1;
                if drain.holders > 0 {
                    return None;
                }
                drains.remove(&self.key).map(|drain| drain.task.is_some())
            })
            .ok()
            .flatten();
        if drained == Some(true) {
            self.group.close_inbox(self.key.1);
        }
    }
}

/// Hands `parcel`, on the slot that accepted it, to its owner `to`, unless
/// it was handed on too often already.
pub(super) fn forward(slot: &Slot, to: SlotId, mut parcel: Parcel) {
    let group = slot.slot_group();
    let Some(moving) = parcel.0.as_mut() else {
        return;
    };
    if to.get() >= group.len() {
        parcel.refuse(Status::internal(format!(
            "the placement named slot {to}, but there are {} slots",
            group.len()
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

/// Hands `parcel` from `slot` to slot `to`, counting it out of one and into
/// the other. If that slot's inbox is closed, the job (and so the parcel)
/// is dropped, which answers the call with `Unavailable`.
pub(super) fn send(slot: &Slot, to: SlotId, parcel: Parcel) {
    let group = slot.slot_group();
    group.counters(slot.id()).routed_out();
    let (id, there) = (group.id(), group.clone());
    let _ = group.handle(to).send(move || {
        there.counters(to).routed_in();
        arrive(id, to, parcel);
    });
}

/// Runs on slot `slot`: gives `parcel` to the slot's server on the lane it
/// arrived on (see [`Receivers::pick`]).
pub(super) fn arrive(group: usize, slot: SlotId, parcel: Parcel) {
    let Some(moving) = parcel.0.as_ref() else {
        return;
    };
    let (lane, alone) = (moving.lane, moving.alone);
    let receiver = RECEIVERS.with(|r| r.pick((group, slot), lane, alone, "a handed-off call"));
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
