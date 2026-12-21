use super::*;

impl CoreRouting {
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
        let core = self
            .core
            .as_ref()
            .expect("an owner elsewhere is found only on a core");
        let (ended, call_ended) = ended();
        let parcel = Parcel(Some(Moving {
            head,
            stream: Box::new(stream),
            content_type: content_type.clone(),
            deadline,
            key: owner.key,
            steered: owner.steered,
            origin: core.id(),
            handoffs: 0,
            ended: call_ended,
            span: tracing::Span::current(),
        }));
        forward(core, owner.core, parcel);
        ended
    }

    /// A call handed to this core, or handed back to it: runs it here, or
    /// sends it on (back to the core that accepted it when this core no
    /// longer owns its key, or to the new owner when this is the accepting
    /// core), or asks the placement first.
    pub(crate) fn receive(&self, mut parcel: Parcel) -> Arrival {
        let Some(moving) = parcel.0.as_ref() else {
            return Arrival::Gone;
        };
        // coverage: unreachable (the cores of one group share one config, so a handed call never meets a core without `route_by`)
        let Some(route) = &self.route else {
            // Nothing here says who owns the key: run it.
            let hint = self.core.as_ref().map(Core::id);
            return match parcel.0.take() {
                Some(moving) => Arrival::Run(moving, hint),
                None => Arrival::Gone,
            };
        };
        let key = moving.key;
        match route.placement.lookup(key) {
            Lookup::Core(owner) => self.settle(parcel, Some(owner)),
            Lookup::Here => self.settle(parcel, None), // coverage: unreachable (the cores of one group share one config, so their lookups agree)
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

    /// Runs a handed call here, or sends it on, now that this core's view
    /// of its owner is `owner` (`None`: no core owns it).
    pub(super) fn settle(&self, mut parcel: Parcel, owner: Option<CoreId>) -> Arrival {
        let Some(core) = &self.core else {
            return match parcel.0.take() {
                Some(moving) => Arrival::Run(moving, None), // coverage: unreachable (the cores of one group share one config, so their lookups agree)
                None => Arrival::Gone,
            };
        };
        let me = core.id();
        let Some(moving) = parcel.0.as_ref() else {
            return Arrival::Gone;
        };
        let (origin, steered) = (moving.origin, moving.steered);
        let hint = match owner {
            Some(owner) if owner != me => {
                if origin != me {
                    // A stale view sent the call here: give it back, unread,
                    // to the core that accepted it, to look the owner up
                    // again.
                    send(core, origin, parcel);
                } else {
                    forward(core, owner, parcel);
                }
                return Arrival::Gone;
            }
            Some(owner) => hint(owner, steered),
            // The accepting core's placement named this core; back on the
            // accepting core itself, nothing named an owner.
            None if origin != me => hint(me, steered), // coverage: unreachable (the cores of one group share one config, so their lookups agree)
            None => None, // coverage: unreachable (the cores of one group share one config, so their lookups agree)
        };
        match parcel.0.take() {
            Some(moving) => Arrival::Run(moving, hint),
            None => Arrival::Gone, // coverage: unreachable (the cores of one group share one config, so their lookups agree)
        }
    }

    /// Starts taking calls handed to this core: claims this server's core,
    /// registers `receiver` for it, and drains the core's inbox. Stops, and
    /// frees the core for another server, when the returned value is
    /// dropped. Fails if another server serves as the core.
    pub(crate) fn serve(
        &self,
        receiver: impl Fn(Parcel) + 'static,
    ) -> Result<Option<Serving>, Error> {
        let Some(core) = self.core.as_ref() else {
            return Ok(None);
        };
        let group = core.core_group();
        let claim = group.claim(core.id()).ok_or_else(|| core_taken(core))?;
        let key = (group.id(), core.id());
        let receiver: Receiver = Rc::new(receiver);
        RECEIVERS.with(|r| r.borrow_mut().insert(key, receiver.clone()));
        let draining = group
            .take_inbox(core.id())
            .map(|inbox| rt::spawn(inbox.run()));
        Ok(Some(Serving {
            _group: group.clone(),
            key,
            receiver,
            _draining: draining,
            _claim: claim,
        }))
    }
}

/// Takes the calls handed to one core.
pub(super) type Receiver = Rc<dyn Fn(Parcel)>;

thread_local! {
    /// The servers on this thread that take handed-off calls, by group and
    /// core. On compio-sim every core lives on one thread.
    static RECEIVERS: RefCell<HashMap<(usize, CoreId), Receiver>> =
        RefCell::new(HashMap::new());
}

/// A server taking handed-off calls for its core, until dropped.
pub(crate) struct Serving {
    /// Keeps the group, and so its id, alive while registered.
    pub(super) _group: CoreGroup,
    pub(super) key: (usize, CoreId),
    pub(super) receiver: Receiver,
    /// The task draining the core's inbox, if the server took it.
    pub(super) _draining: Option<rt::JoinHandle<()>>,
    /// Keeps other servers off the core; dropped last, after the receiver
    /// is gone.
    pub(super) _claim: CoreClaim,
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = RECEIVERS.try_with(|r| {
            let mut r = r.borrow_mut();
            if r.get(&self.key)
                .is_some_and(|current| Rc::ptr_eq(current, &self.receiver))
            {
                r.remove(&self.key);
            } // coverage: unreachable (the cores of one group share one config, so their lookups agree)
        });
    }
}

/// Hands `parcel`, on the core that accepted it, to its owner `to`, unless
/// it was handed on too often already.
pub(super) fn forward(core: &Core, to: CoreId, mut parcel: Parcel) {
    let group = core.core_group();
    let Some(moving) = parcel.0.as_mut() else {
        return;
    };
    if to.get() >= group.len() {
        parcel.refuse(Status::internal(format!(
            "the placement named core {to}, but there are {} cores",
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
    send(core, to, parcel);
}

/// Hands `parcel` from `core` to core `to`, counting it out of one and into
/// the other. If that core's inbox is closed, the job (and so the parcel)
/// is dropped, which answers the call with `Unavailable`.
pub(super) fn send(core: &Core, to: CoreId, parcel: Parcel) {
    let group = core.core_group();
    group.counters(core.id()).routed_out();
    let (id, there) = (group.id(), group.clone());
    let _ = group.handle(to).send(move || {
        there.counters(to).routed_in();
        arrive(id, to, parcel);
    });
}

/// Runs on core `core`: gives `parcel` to the server there.
pub(super) fn arrive(group: usize, core: CoreId, parcel: Parcel) {
    let receiver = RECEIVERS.with(|r| r.borrow().get(&(group, core)).cloned());
    match receiver {
        Some(receiver) => receiver(parcel),
        // No server takes calls for this core here: dropping the parcel
        // answers `Unavailable`.
        None => drop(parcel),
    }
}
