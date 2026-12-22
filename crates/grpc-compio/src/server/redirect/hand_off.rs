use super::*;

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
            handoffs: 0,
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
        // coverage: unreachable (the slots of one group share one config, so a handed call never meets a slot without `route_by`)
        let Some(route) = &self.route else {
            // Nothing here says who owns the key: run it.
            let hint = self.slot.as_ref().map(Slot::id);
            return match parcel.0.take() {
                Some(moving) => Arrival::Run(moving, hint),
                None => Arrival::Gone,
            };
        };
        let key = moving.key;
        match route.placement.lookup(key) {
            Lookup::Slot(owner) => self.settle(parcel, Some(owner)),
            Lookup::Here => self.settle(parcel, None), // coverage: unreachable (the slots of one group share one config, so their lookups agree)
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
                Some(moving) => Arrival::Run(moving, None), // coverage: unreachable (the slots of one group share one config, so their lookups agree)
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
            None if origin != me => hint(me, steered), // coverage: unreachable (the slots of one group share one config, so their lookups agree)
            None => None, // coverage: unreachable (the slots of one group share one config, so their lookups agree)
        };
        match parcel.0.take() {
            Some(moving) => Arrival::Run(moving, hint),
            None => Arrival::Gone, // coverage: unreachable (the slots of one group share one config, so their lookups agree)
        }
    }

    /// Starts taking calls handed to this slot: claims this server's slot,
    /// registers `receiver` for it, and drains the slot's inbox. Stops, and
    /// frees the slot for another server, when the returned value is
    /// dropped. Fails if another server serves as the slot.
    pub(crate) fn serve(
        &self,
        receiver: impl Fn(Parcel) + 'static,
    ) -> Result<Option<Serving>, Error> {
        let Some(slot) = self.slot.as_ref() else {
            return Ok(None);
        };
        let group = slot.slot_group();
        let claim = group.claim(slot.id()).ok_or_else(|| slot_taken(slot))?;
        let key = (group.id(), slot.id());
        let receiver: Receiver = Rc::new(receiver);
        RECEIVERS.with(|r| r.borrow_mut().insert(key, receiver.clone()));
        let draining = group
            .take_inbox(slot.id())
            .map(|inbox| rt::spawn(inbox.run()));
        Ok(Some(Serving {
            group: group.clone(),
            key,
            receiver,
            draining,
            _claim: claim,
        }))
    }
}

/// Takes the calls handed to one slot.
pub(super) type Receiver = Rc<dyn Fn(Parcel)>;

thread_local! {
    /// The servers on this thread that take handed-off calls, by group and
    /// slot. On compio-sim every slot lives on one thread.
    static RECEIVERS: RefCell<HashMap<(usize, SlotId), Receiver>> =
        RefCell::new(HashMap::new());
}

/// A server taking handed-off calls for its slot, until dropped.
pub(crate) struct Serving {
    /// Keeps the group, and so its id, alive while registered.
    pub(super) group: SlotGroup,
    pub(super) key: (usize, SlotId),
    pub(super) receiver: Receiver,
    /// The task draining the slot's inbox, if the server took it. The
    /// inbox is closed when serving ends, so a call handed to the slot
    /// then fails at once, rather than waiting in the inbox until the
    /// cancelled task is dropped (which compio-sim does later).
    pub(super) draining: Option<rt::JoinHandle<()>>,
    /// Keeps other servers off the slot; dropped last, after the receiver
    /// is gone.
    pub(super) _claim: SlotClaim,
}

impl Drop for Serving {
    fn drop(&mut self) {
        if self.draining.take().is_some() {
            self.group.close_inbox(self.key.1);
        }
        let _ = RECEIVERS.try_with(|r| {
            let mut r = r.borrow_mut();
            if r.get(&self.key)
                .is_some_and(|current| Rc::ptr_eq(current, &self.receiver))
            {
                r.remove(&self.key);
            } // coverage: unreachable (the slots of one group share one config, so their lookups agree)
        });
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

/// Runs on slot `slot`: gives `parcel` to the server there.
pub(super) fn arrive(group: usize, slot: SlotId, parcel: Parcel) {
    let receiver = RECEIVERS.with(|r| r.borrow().get(&(group, slot)).cloned());
    match receiver {
        Some(receiver) => receiver(parcel),
        // No server takes calls for this slot here: dropping the parcel
        // answers `Unavailable`.
        None => drop(parcel),
    }
}
