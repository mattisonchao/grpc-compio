use super::*;

/// Where the addresses come from.
pub(super) enum Source {
    /// `Channel::balance_list` (or a channel to one endpoint): these
    /// endpoints.
    List(Vec<Endpoint>),
    /// A resolver, whose addresses are dialed with the settings and
    /// authority of this template.
    Resolver(Box<Endpoint>),
    /// `Channel::balance_channel`: the endpoints inserted, each dialed with
    /// its own settings; none applies to the whole channel.
    Given,
}

impl Source {
    pub(super) fn endpoint_of(&self, target: &Target) -> (Endpoint, Rc<[SocketAddr]>) {
        match (self, target) {
            (Source::List(endpoints), Target::Endpoint(i)) => (endpoints[*i].clone(), Rc::new([])),
            (Source::Resolver(template), Target::Addresses(addresses)) => {
                (Endpoint::clone(template), addresses.clone())
            }
            (Source::Given, Target::Given(given)) => (given.endpoint().clone(), Rc::new([])),
            _ => unreachable!("targets match their source"), // coverage: unreachable (targets match their source)
        }
    }

    /// What channelz names the channel's target.
    pub(super) fn target(&self) -> String {
        match self {
            Source::List(endpoints) => endpoints
                .iter()
                .map(|e| e.uri().to_string())
                .collect::<Vec<_>>()
                .join(","),
            Source::Resolver(template) => template.uri().to_string(),
            Source::Given => String::new(), // coverage: unreachable (channelz and metrics need defaults)
        }
    }

    /// The endpoint whose settings apply to every call.
    pub(super) fn defaults(&self) -> Option<&Endpoint> {
        match self {
            Source::List(endpoints) => endpoints.first(),
            Source::Resolver(template) => Some(template),
            Source::Given => None,
        }
    }
}

impl ChannelShared {
    /// Starts the driver, if not yet.
    pub(super) fn start(&self) {
        let mut driver = self.driver.borrow_mut();
        if driver.is_some() || self.shut.get() {
            return;
        }
        let node = self
            .source
            .defaults()
            .and_then(Endpoint::channelz_value)
            .map(|channelz| Rc::new(channelz.channel(self.source.target())));
        self.channelz.replace(node.clone());
        let mut owner = match &*self.source {
            Source::List(endpoints) => {
                ChannelOwner::with_endpoints(self.policy.clone(), endpoints.len(), rt::random_u64())
            }
            Source::Resolver(_) | Source::Given => {
                ChannelOwner::new(self.policy.clone(), self.registry.clone(), rt::random_u64())
            }
        };
        if let Some(defaults) = self.source.defaults() {
            let metrics = defaults.metrics_scope(&self.source.target());
            if metrics.is_enabled() {
                owner.set_metrics(metrics);
            }
            let delay = defaults.happy_eyeballs_delay_value();
            if delay != super::super::owner::happy_eyeballs::CONNECTION_ATTEMPT_DELAY {
                owner.set_attempt_delay(delay);
            }
        }
        *driver = Some(rt::spawn(run(
            owner,
            self.source.clone(),
            self.board.clone(),
            self.commands.clone(),
            self.resolver.take(),
            Idleness {
                activity: self.activity.clone(),
                timeout: self
                    .source
                    .defaults()
                    .and_then(Endpoint::idle_timeout_value),
            },
            node,
        )));
    }
}

/// What the driver's idle timer needs: the channel's calls, and its idle
/// timeout.
pub(super) struct Idleness {
    pub(super) activity: Rc<Activity>,
    pub(super) timeout: Option<Duration>,
}

/// The channel's driver. Runs until the channel is dropped.
pub(super) async fn run(
    mut owner: ChannelOwner,
    source: Rc<Source>,
    board: Rc<Board<Backend>>,
    commands: Rc<Queue<Command>>,
    mut resolver: Option<ResolverTask>,
    idleness: Idleness,
    node: Option<Rc<ChannelNode>>,
) {
    let Idleness {
        activity,
        timeout: idle_timeout,
    } = idleness;
    let reports: Rc<Queue<Report>> = Rc::default();
    let resolve_now: Rc<Queue<()>> = Rc::default();
    // The keep-alive interval of the channel's new connections, once a
    // server has said its pings came too often (gRFC A8: doubled for the
    // channel, so it outlives the subchannel that heard it).
    let keep_alive: Rc<Cell<Option<Duration>>> = Rc::default();
    // Where subchannels record their metrics (gRFC A94).
    let metrics = source
        .defaults()
        .map(|defaults| defaults.metrics_scope(&source.target()))
        .unwrap_or_default();
    let mut resolving: Option<rt::JoinHandle<()>> = None;
    let mut subchannels: BTreeMap<SubchannelId, (Rc<SubchannelHandle>, rt::JoinHandle<()>)> =
        BTreeMap::new();
    let mut taken = Vec::new();
    let mut reported = Vec::new();
    let mut actions = Vec::new();
    let mut idle = IdleTimer::new(idle_timeout, rt::now());
    let mut idle_sleep: Option<(Instant, Sleep)> = None;
    let policy_waker = owner.waker().clone();
    // The policy's next deadline, and its sleep.
    let mut timer: Option<(Instant, Sleep)> = None;
    poll_fn(|cx| {
        loop {
            let _ = commands.poll_drain(cx, &mut taken);
            let _ = reports.poll_drain(cx, &mut reported);
            // The idle timer: armed at its deadline, which moves on each look.
            while let Some(at) = idle.poll_timeout() {
                if idle_sleep.as_ref().is_none_or(|(armed, _)| *armed != at) {
                    idle_sleep = Some((at, Box::pin(rt::sleep_until(at))));
                }
                let (_, sleep) = idle_sleep.as_mut().expect("armed");
                if sleep.as_mut().poll(cx).is_pending() {
                    break;
                }
                idle_sleep = None;
                if idle.on_timer(rt::now(), &activity) == IdleAction::EnterIdle {
                    tracing::debug!("no calls for the idle timeout; the channel goes idle");
                    owner.handle(Event::EnterIdle, rt::now(), &mut actions);
                }
            }
            let mut fired = timer
                .as_mut()
                .is_some_and(|(_, sleep)| sleep.as_mut().poll(cx).is_ready());
            if fired {
                timer = None;
            }
            // The policy asked to be run again: check its timer now.
            fired |= policy_waker.poll_woken(cx);
            if taken.is_empty() && reported.is_empty() && actions.is_empty() && !fired {
                return Poll::<()>::Pending;
            }
            let now = rt::now();
            for report in reported.drain(..) {
                let event = match report {
                    Report::State(id, state) => Event::Subchannel { id, state },
                    Report::Conns(id) => Event::SubchannelConns { id },
                };
                owner.handle(event, now, &mut actions);
            }
            if fired {
                owner.handle(Event::Timer, now, &mut actions);
            }
            for command in taken.drain(..) {
                let event = match command {
                    Command::ExitIdle => {
                        if idle.is_idle() {
                            idle.on_exit_idle(rt::now(), &activity);
                        }
                        Event::ExitIdle
                    }
                    Command::Resolved(update) => {
                        if let Some(node) = &node {
                            trace_resolution(node, &update);
                        }
                        Event::Resolved(update)
                    }
                    Command::Connect(id) => Event::Connect { id },
                    Command::LoadReport(id, report) => Event::LoadReport { id, report },
                    Command::Close => Event::Close,
                    Command::Shutdown => Event::Shutdown,
                };
                owner.handle(event, now, &mut actions);
            }
            for action in actions.drain(..) {
                match action {
                    Action::StartResolver => {
                        if let Some(task) = resolver.take() {
                            resolving =
                                Some(rt::spawn(task(commands.clone(), resolve_now.clone())));
                        } // coverage: unreachable (the resolver starts once)
                    }
                    Action::StopResolver => {
                        resolver = None;
                        drop(resolving.take());
                    }
                    Action::RequestResolution => resolve_now.push(()),
                    Action::CreateSubchannel {
                        id,
                        target,
                        security,
                        labels,
                    } => {
                        let (mut endpoint, addresses) = source.endpoint_of(&target);
                        if !owner.checks_health() {
                            endpoint = endpoint.without_health_check();
                        }
                        let sub = node.as_ref().map(|node| {
                            let name = addresses
                                .first()
                                .map_or_else(|| endpoint.uri().to_string(), |a| a.to_string());
                            node.subchannel(name)
                        });
                        let endpoint = with_security(endpoint, security);
                        let metrics = SubchannelMetrics {
                            scope: metrics.clone(),
                            labels,
                            security_level: subchannel::security_label(endpoint.protection()),
                        };
                        let handle = SubchannelHandle::new(
                            endpoint,
                            addresses,
                            sub,
                            keep_alive.clone(),
                            metrics,
                        );
                        let task = rt::spawn(subchannel::run(id, handle.clone(), reports.clone()));
                        subchannels.insert(id, (handle, task));
                    }
                    Action::ConnectSubchannel { id } => {
                        if let Some((handle, _)) = subchannels.get(&id) {
                            handle.commands.push(SubCommand::Connect);
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::StopConnecting { id } => {
                        if let Some((handle, _)) = subchannels.get(&id) {
                            handle.commands.push(SubCommand::StopConnecting);
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::ReorderSubchannel { id, addresses } => {
                        if let Some((handle, _)) = subchannels.get(&id) {
                            handle.commands.push(SubCommand::Reorder(addresses));
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::RemoveSubchannel { id } => {
                        if let Some((handle, task)) = subchannels.remove(&id) {
                            // It finishes its calls on its own.
                            handle.commands.push(SubCommand::Drain);
                            task.detach();
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::CloseSubchannel { id } => {
                        if let Some((handle, task)) = subchannels.remove(&id) {
                            let closed = Status::cancelled("the channel was closed");
                            handle.commands.push(SubCommand::CloseAll(closed));
                            handle.commands.push(SubCommand::Drain);
                            task.detach();
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::Publish => {
                        if let Some(node) = &node {
                            node.set_state(connectivity(owner.view()));
                        }
                        board.publish(snapshot(&owner, &subchannels));
                    }
                }
            }
            // Sleep until the policy's next deadline.
            match (owner.poll_timeout(), &timer) {
                (Some(at), Some((armed, _))) if *armed == at => {}
                (Some(at), _) => timer = Some((at, Box::pin(rt::sleep_until(at)))),
                (None, _) => timer = None,
            }
        }
    })
    .await;
    drop(resolving); // coverage: unreachable (the driver loop runs while the channel lives)
} // coverage: unreachable (the driver loop runs while the channel lives)

/// The snapshot of what the owner publishes, with the subchannels' handles.
pub(super) fn snapshot(
    owner: &ChannelOwner,
    subchannels: &BTreeMap<SubchannelId, (Rc<SubchannelHandle>, rt::JoinHandle<()>)>,
) -> Snapshot<Backend> {
    let backend = |id: &SubchannelId| {
        subchannels.get(id).map(|(handle, _)| {
            Backend::new(
                handle.endpoint.uri().clone(),
                handle.addresses.first().copied(),
                handle.clone(),
            )
        })
    };
    let handles = subchannels
        .keys()
        .filter_map(|id| Some((*id, backend(id)?)))
        .collect();
    let (ready_ids, ready): (Vec<SubchannelId>, Vec<Backend>) = owner
        .ready_ids()
        .iter()
        .filter_map(|id| Some((*id, backend(id)?)))
        .unzip();
    Snapshot::new(owner.view(), handles, ready_ids.into(), ready.into())
}

/// Runs the resolver, handing each result to the channel, and asks it to
/// look again when the channel wants.
pub(super) async fn resolve<R: NameResolver>(
    mut resolver: R,
    commands: Rc<Queue<Command>>,
    resolve_now: Rc<Queue<()>>,
) {
    let mut asked = Vec::new();
    loop {
        let result = {
            let mut next = pin!(resolver.next());
            poll_fn(|cx| {
                if let Poll::Ready(result) = next.as_mut().poll(cx) {
                    return Poll::Ready(Some(result));
                }
                resolve_now.poll_drain(cx, &mut asked).map(|()| None)
            })
            .await
        };
        match result {
            Some(update) => commands.push(Command::Resolved(update)),
            None => {
                asked.clear();
                resolver.resolve_now();
            }
        }
    }
}

/// A channel's state, as channelz reports it.
pub(super) fn connectivity(view: View<'_>) -> ConnectivityState {
    if view.shut {
        return ConnectivityState::Shutdown;
    }
    match view.state {
        SubchannelState::Idle => ConnectivityState::Idle,
        SubchannelState::Connecting => ConnectivityState::Connecting,
        SubchannelState::TransientFailure(_) => ConnectivityState::TransientFailure,
        SubchannelState::Ready => ConnectivityState::Ready,
    }
}

/// Adds a resolver result to the channel's trace.
pub(super) fn trace_resolution(node: &ChannelNode, update: &Result<ResolverUpdate, Status>) {
    match update {
        Ok(update) => node.trace(
            Severity::Info,
            format!(
                "Resolution returned {} addresses",
                update
                    .endpoints
                    .iter()
                    .map(|e| e.addresses.len())
                    .sum::<usize>()
            ),
        ),
        Err(status) => node.trace(
            Severity::Warning,
            format!("Resolution failed: {}", status.message()),
        ),
    }
}
