use super::*;

/// An immutable picture of what calls may do, published by the channel's
/// owner: the policy's state and picker, and a handle (`H`) to each
/// subchannel's connections.
pub(crate) struct Snapshot<H> {
    pub(super) state: SubchannelState,
    pub(super) picker: Rc<dyn EndpointPicker>,
    pub(super) handles: BTreeMap<SubchannelId, H>,
    /// What a custom picker chooses among, and their ids.
    pub(super) ready: Box<[H]>,
    pub(super) ready_ids: Box<[SubchannelId]>,
    pub(super) config_selector: Option<Rc<dyn ConfigSelector>>,
    pub(super) service_config: Option<Rc<ServiceConfig>>,
    pub(super) resolved: bool,
    /// The channel was shut down: every call fails, even one that waits
    /// for ready.
    pub(super) shut: bool,
}

impl<H> std::fmt::Debug for Snapshot<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("state", &self.state)
            .field("subchannels", &self.handles.len())
            .finish_non_exhaustive()
    }
}

/// A custom picker over the ready handles: returns an index, which wraps.
pub(crate) type Choose<'a, H> = &'a dyn Fn(&[H]) -> usize;

/// The outcome of a pick.
#[derive(Debug)]
pub(crate) enum Pick<'a, H> {
    /// Go on this subchannel, and finish the tracker when the call ends.
    Go {
        id: SubchannelId,
        handle: &'a H,
        tracker: CallTracker,
        /// Metadata the picker adds to the call.
        metadata: Option<MetadataMap>,
        /// The `:authority` the picker gives the call.
        authority: Option<Authority>,
        /// The optional labels the picker named for the call.
        labels: OptionalLabels,
    },
    /// Wait for the next snapshot. With `exit_idle`, first tell the owner
    /// ([`Event::ExitIdle`]); with `connect`, ask it to connect that
    /// subchannel ([`Event::Connect`]).
    Queue {
        exit_idle: bool,
        connect: Option<SubchannelId>,
    },
    /// Fail the call.
    Fail(Status),
}

impl<H> Snapshot<H> {
    /// Idle: the first call wakes the owner.
    pub(crate) fn idle() -> Self {
        Snapshot {
            state: SubchannelState::Idle,
            picker: fixed_picker(&SubchannelState::Idle),
            handles: BTreeMap::new(),
            ready: Box::new([]),
            ready_ids: Box::new([]),
            config_selector: None,
            service_config: None,
            resolved: false,
            shut: false,
        }
    }

    /// Shut down: every call fails.
    pub(crate) fn shutdown() -> Self {
        Snapshot {
            shut: true,
            ..Self::idle()
        }
    }

    pub(crate) fn new(
        view: View<'_>,
        handles: BTreeMap<SubchannelId, H>,
        ready_ids: Box<[SubchannelId]>,
        ready: Box<[H]>,
    ) -> Self {
        debug_assert_eq!(ready_ids.len(), ready.len());
        Snapshot {
            state: view.state.clone(),
            picker: view.picker.clone(),
            handles,
            ready,
            ready_ids,
            config_selector: view.config_selector.cloned(),
            service_config: view.service_config.cloned(),
            resolved: view.resolved,
            shut: view.shut,
        }
    }

    /// Picks for `call`. With `custom`, a ready channel lets it choose
    /// among the ready subchannels (never empty; the index wraps around).
    pub(crate) fn pick(
        &self,
        call: &PickArgs<'_>,
        wait_for_ready: bool,
        custom: Option<Choose<'_, H>>,
    ) -> Pick<'_, H> {
        if self.shut {
            return Pick::Fail(shut_down());
        }
        // `grpc.client.pick`: under compio-sim a fault rule can fail the pick,
        // as a picker that fails it: a wait-for-ready call queues for the
        // next picker instead.
        #[cfg(compio_sim)]
        if let Some(crate::rt::sim::fault::Fault::Status(status)) =
            crate::rt::sim::fault::hit(crate::rt::sim::fault::Site::ClientPick, Some(call.path))
        {
            return match wait_for_ready {
                true => Pick::Queue {
                    exit_idle: false,
                    connect: None,
                },
                false => Pick::Fail(status),
            };
        }
        if let Some(choose) = custom
            && self.state.is_ready()
            && !self.ready.is_empty()
        {
            let i = choose(&self.ready) % self.ready.len();
            return Pick::Go {
                id: self.ready_ids[i],
                handle: &self.ready[i],
                tracker: CallTracker::default(),
                metadata: None,
                authority: None,
                labels: OptionalLabels::default(),
            };
        }
        let queue = |exit_idle, connect| Pick::Queue { exit_idle, connect };
        match self.picker.pick(call) {
            PickResult::Ready(mut picked) => match self.handles.get(&picked.endpoint) {
                Some(handle) => Pick::Go {
                    id: picked.endpoint,
                    handle,
                    metadata: picked.take_metadata(),
                    authority: picked.take_authority(),
                    labels: picked.take_labels(),
                    tracker: picked.tracker,
                },
                // Gone since: the owner publishes again.
                None => queue(false, None),
            },
            PickResult::Queue => queue(false, None),
            PickResult::Connect(id) => queue(false, Some(id)),
            PickResult::ExitIdle => queue(true, None),
            PickResult::Fail(_) if wait_for_ready => queue(false, None),
            PickResult::Fail(status) | PickResult::Drop(status) => Pick::Fail(status),
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.state.is_ready()
    }

    /// The channel's connectivity state, as this snapshot shows it.
    pub(crate) fn connectivity(&self) -> ConnectivityState {
        if self.shut {
            return ConnectivityState::Shutdown;
        }
        match &self.state {
            SubchannelState::Idle => ConnectivityState::Idle,
            SubchannelState::Connecting => ConnectivityState::Connecting,
            SubchannelState::Ready => ConnectivityState::Ready,
            SubchannelState::TransientFailure(_) => ConnectivityState::TransientFailure,
        }
    }

    /// Whether the channel has had a resolver result.
    pub(crate) fn is_resolved(&self) -> bool {
        self.resolved
    }

    /// The resolver's config selector, for the call path to consult.
    pub(crate) fn config_selector(&self) -> Option<&Rc<dyn ConfigSelector>> {
        self.config_selector.as_ref()
    }

    /// The resolver's service config; `None` leaves the channel's own.
    pub(crate) fn service_config(&self) -> Option<&Rc<ServiceConfig>> {
        self.service_config.as_ref()
    }
}

/// What a call on a shut-down channel ends with.
pub(crate) fn shut_down() -> Status {
    Status::cancelled("grpc: the client connection is closing")
}

/// The board calls read the channel's snapshot from.
pub(crate) type Board<H> = Watch<Snapshot<H>>;

/// A value one owner publishes and others read: the channel's snapshot, or
/// a subchannel's connections. Only the owner's driver publishes; readers
/// clone the current `Rc` and hold no borrow.
pub(crate) struct Watch<T> {
    pub(super) current: RefCell<Rc<T>>,
    pub(super) version: Cell<u64>,
    pub(super) waiters: RefCell<Vec<Waker>>,
}

impl<T> Watch<T> {
    pub(crate) fn new(initial: T) -> Self {
        Watch {
            current: RefCell::new(Rc::new(initial)),
            version: Cell::new(0),
            waiters: RefCell::new(Vec::new()),
        }
    }

    /// The latest value and its version.
    pub(crate) fn current(&self) -> (Rc<T>, u64) {
        (self.current.borrow().clone(), self.version.get())
    }

    /// Replaces the value and wakes everyone waiting for a change.
    pub(crate) fn publish(&self, value: T) {
        let old = self.current.replace(Rc::new(value));
        self.version.set(self.version.get() + 1);
        // Wake outside any borrow; the old value may hold the last
        // reference to something with a destructor.
        let waiters = self.waiters.take();
        drop(old);
        for waker in waiters {
            waker.wake();
        }
    }

    /// Ready once a value newer than `version` is published.
    pub(crate) fn poll_changed(&self, cx: &mut Context<'_>, version: u64) -> Poll<()> {
        if self.version.get() != version {
            return Poll::Ready(());
        }
        let mut waiters = self.waiters.borrow_mut();
        if !waiters.iter().any(|w| w.will_wake(cx.waker())) {
            waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }

    /// Waits until a value newer than `version` is published.
    pub(crate) async fn changed(&self, version: u64) {
        poll_fn(|cx| self.poll_changed(cx, version)).await
    }
}
