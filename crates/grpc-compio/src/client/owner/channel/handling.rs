use super::*;

/// How many times in a row the policy may ask for other own endpoints in
/// answer to hearing its last ones, before the channel stops asking it.
pub(super) const MAX_OWN_ROUNDS: usize = 8;

impl ChannelOwner {
    /// Handles `event` at time `now`, pushing what to do onto `out`.
    pub(crate) fn handle(&mut self, event: Event, now: Instant, out: &mut Vec<Action>) {
        if self.shut {
            return;
        }
        match event {
            Event::ExitIdle => {
                if !self.resolver_started {
                    self.resolver_started = true;
                    out.push(Action::StartResolver);
                }
                self.wants_connection = true;
                if !self.active {
                    self.active = true;
                    if let Some(update) = self.latest.clone() {
                        self.apply(update, now, out);
                    }
                } else if matches!(self.state, SubchannelState::Idle) {
                    self.wants_connection = false;
                    self.lb.exit_idle(now, &mut self.out);
                    self.drain(out);
                }
            }
            Event::Resolved(update) => {
                self.latest = Some(update.clone());
                if self.active {
                    self.apply(update, now, out);
                }
            }
            Event::Subchannel { id, state } => {
                let Some(known) = self.subchannels.get_mut(&id) else {
                    return;
                };
                known.state = state.clone();
                self.lb.endpoint_state(id, &state, now, &mut self.out);
                self.drain(out);
            }
            Event::SubchannelConns { id } => {
                if self.ready_ids().contains(&id) {
                    out.push(Action::Publish);
                }
            }
            Event::EnterIdle => {
                // Like Close, but no call is in progress: the subchannels
                // drain rather than fail anything.
                self.active = false;
                for id in std::mem::take(&mut self.subchannels).into_keys() {
                    out.push(Action::RemoveSubchannel { id });
                }
                self.by_target.clear();
                self.lb = GracefulSwitch::new(self.context());
                self.out = Output::default();
                self.own.clear();
                self.own_changed = false;
                self.state = SubchannelState::Idle;
                self.picker = fixed_picker(&SubchannelState::Idle);
                out.push(Action::Publish);
            }
            Event::Connect { id } => {
                if self.subchannels.contains_key(&id) {
                    out.push(Action::ConnectSubchannel { id });
                }
            }
            Event::LoadReport { id, report } => {
                if self.active && self.subchannels.contains_key(&id) {
                    self.lb.load_report(id, &report, now, &mut self.out);
                    self.drain(out);
                }
            }
            Event::Timer => {
                if self.poll_timeout().is_some_and(|at| at <= now) {
                    self.lb.timer(now, &mut self.out);
                    self.drain(out);
                }
            }
            Event::Close => self.close(out),
            Event::Shutdown => {
                self.shut = true;
                self.close(out);
                if self.resolver_started {
                    out.push(Action::StopResolver);
                }
            }
        }
        // The policy asked for other endpoints of its own: it hears them.
        if self.active && std::mem::take(&mut self.own_changed) {
            self.give(now, out);
        }
    }

    /// Closes every subchannel, failing their calls, and starts over idle.
    pub(super) fn close(&mut self, out: &mut Vec<Action>) {
        self.active = false;
        self.wants_connection = false;
        for id in std::mem::take(&mut self.subchannels).into_keys() {
            out.push(Action::CloseSubchannel { id });
        }
        self.by_target.clear();
        self.lb = GracefulSwitch::new(self.context());
        self.out = Output::default();
        self.own.clear();
        self.own_changed = false;
        self.state = SubchannelState::Idle;
        self.picker = fixed_picker(&SubchannelState::Idle);
        out.push(Action::Publish);
    }

    /// The policy config in force: the resolver's service config's, or the
    /// channel's own.
    pub(super) fn config(&self) -> Rc<dyn LbConfig> {
        match &self.resolver_config {
            Some(Some(config)) => config.clone(),
            _ => self.default_config.clone(),
        }
    }

    /// Takes the service config and config selector of an update, as gRPC
    /// C++ does (client_channel.cc, `OnResolverResultChangedLocked`): none
    /// means the channel's own config; a valid one is used whole, its
    /// policy and its method configs; an invalid one keeps the last valid
    /// config and selector, and with none before it is the update's error.
    pub(super) fn take_service_config(
        &mut self,
        json: Option<&str>,
        selector: Option<Rc<dyn ConfigSelector>>,
    ) -> Result<(), Status> {
        let Some(json) = json else {
            self.resolver_config = Some(None);
            self.service_config = None;
            self.config_selector = selector;
            return Ok(());
        };
        let parsed = json.parse::<ServiceConfig>().and_then(|sc| {
            let policy = self.registry.select(&sc)?;
            Ok((sc, policy))
        });
        match parsed {
            Ok((config, policy)) => {
                self.resolver_config = Some(policy);
                self.service_config = Some(Rc::new(config));
                self.config_selector = selector;
                Ok(())
            }
            Err(e) if self.resolver_config.is_some() => {
                tracing::warn!(error = %e, "ignoring an invalid service config from the resolver");
                Ok(())
            }
            Err(e) => Err(Status::unavailable(format!("invalid service config: {e}"))),
        }
    }

    /// Gives the policy a resolver result: subchannels for new endpoints
    /// first, then the update, then the removal of endpoints that went. An
    /// error keeps the endpoints, the config and the config selector.
    pub(super) fn apply(
        &mut self,
        update: Result<ResolverUpdate, Status>,
        now: Instant,
        out: &mut Vec<Action>,
    ) {
        let config = self.service_config.clone();
        let selector = self.config_selector.clone();
        let update = update.and_then(|update| {
            self.take_service_config(update.service_config.as_deref(), update.config_selector)?;
            self.attributes = update.attributes;
            Ok(update.endpoints)
        });
        match update {
            Ok(endpoints) => {
                self.resolved = endpoints;
                self.resolver_error = None;
            }
            Err(status) => self.resolver_error = Some(status),
        }
        self.give(now, out);
        // Calls take a new service config or config selector at once,
        // whether or not the policy's picker changed, as gRPC C++ swaps it
        // into the data plane on its own (client_channel.cc:1196-1232).
        let changed =
            !same(&config, &self.service_config) || !same(&selector, &self.config_selector);
        if changed && !out.iter().any(|a| matches!(a, Action::Publish)) {
            out.push(Action::Publish);
        }
    }

    /// Gives the policy the resolver's endpoints (or its error) and the
    /// policy's own ones, until the policy stops asking for other own
    /// ones; then removes the subchannels of neither.
    pub(super) fn give(&mut self, now: Instant, out: &mut Vec<Action>) {
        let mut keep = HashSet::new();
        for _ in 0..MAX_OWN_ROUNDS {
            keep.clear();
            let endpoints = match &self.resolver_error {
                Some(status) => Err(status.clone()),
                None => {
                    let resolved = self.resolved.clone();
                    let mut listed = HashSet::new();
                    let mut endpoints = Vec::with_capacity(resolved.len());
                    for e in resolved {
                        let endpoint = self.endpoint_for(e, out);
                        keep.insert(endpoint.id);
                        // Every policy child gets its own endpoints: two
                        // endpoints that share a subchannel (one connection)
                        // but sit at different paths, as two xDS clusters
                        // with one backend address do, both go to the policy
                        // (#135). The same subchannel twice at one path is
                        // one endpoint.
                        if listed.insert((endpoint.id, endpoint.path.clone())) {
                            endpoints.push(endpoint);
                        }
                    }
                    Ok(endpoints)
                }
            };
            let mut attributes = self.attributes.clone();
            if !self.own.is_empty() {
                let own: Vec<EndpointState> = self
                    .own
                    .clone()
                    .into_iter()
                    .map(|e| self.endpoint_for(e, out))
                    .collect();
                keep.extend(own.iter().map(|e| e.id));
                attributes = attributes.with(OwnEndpoints { endpoints: own });
            }
            // A list the policy can't use is published as a failure by the
            // policy itself.
            let _ = self.lb.update(
                Update {
                    endpoints,
                    config: self.config(),
                    attributes,
                },
                now,
                &mut self.out,
            );
            self.drain(out);
            if !std::mem::take(&mut self.own_changed) {
                break;
            }
        }
        // A call waits on the idle picker it saw before this update. If the
        // policy kept that same picker (a lazy one), nothing wakes the call:
        // leave idle for it now.
        let unchanged = Rc::ptr_eq(&self.picker, &fixed_picker(&SubchannelState::Idle));
        if std::mem::take(&mut self.wants_connection) && unchanged {
            self.lb.exit_idle(now, &mut self.out);
            self.drain(out);
        }
        // After an error, the resolver's endpoints stay.
        if self.resolver_error.is_some() {
            keep.extend(self.subchannels.keys().copied());
        }
        let removed: Vec<SubchannelId> = self
            .subchannels
            .keys()
            .filter(|id| !keep.contains(id))
            .copied()
            .collect();
        for id in removed {
            if let Some(sub) = self.subchannels.remove(&id) {
                self.by_target
                    .remove(&(sub.target.identity(), sub.security, sub.labels));
                out.push(Action::RemoveSubchannel { id });
            } // coverage: unreachable (a removed id is always in the map)
        }
    }

    /// The policy's view of endpoint `e`, with the subchannel it names,
    /// made now if new.
    pub(super) fn endpoint_for(
        &mut self,
        e: ResolvedEndpoint,
        out: &mut Vec<Action>,
    ) -> EndpointState {
        let target = match (
            e.attributes.get::<ListIndex>(),
            e.attributes.get::<GivenEndpoint>(),
        ) {
            (Some(ListIndex(i)), _) => Target::Endpoint(*i),
            (None, Some(given)) => Target::Given(given.clone()),
            (None, None) => Target::Addresses(e.addresses.into()),
        };
        let security = dial_security(&e.attributes);
        let security_key = security.as_ref().map(|s| s.key.clone());
        let labels = metric_labels(&e.attributes);
        let identity = (target.identity(), security_key.clone(), labels.clone());
        let id = match self.by_target.get(&identity) {
            Some(id) => {
                // The same endpoint, maybe with its addresses in a new
                // order: its connections stay, and later dials take the new
                // order (gRFC A61).
                if let Some(sub) = self.subchannels.get_mut(id)
                    && sub.target != target
                    && let Target::Addresses(addresses) = &target
                {
                    sub.target = target.clone();
                    out.push(Action::ReorderSubchannel {
                        id: *id,
                        addresses: addresses.clone(),
                    });
                }
                *id
            }
            None => {
                self.last_id += 1;
                let id = self.last_id;
                self.by_target.insert(identity, id);
                self.subchannels.insert(
                    id,
                    Sub {
                        target: target.clone(),
                        security: security_key,
                        labels: labels.clone(),
                        state: SubchannelState::Idle,
                    },
                );
                out.push(Action::CreateSubchannel {
                    id,
                    target: target.clone(),
                    security,
                    labels,
                });
                id
            }
        };
        let mut endpoint =
            EndpointState::new(id, e.hash_key.unwrap_or_else(|| target.hash_key().into()));
        if let Target::Addresses(addresses) = &target {
            endpoint.addresses = addresses.clone();
        }
        endpoint.weight = e.weight;
        endpoint.path = e.path;
        endpoint.attributes = e.attributes;
        endpoint
    }

    /// Turns what the policy asked into actions.
    pub(super) fn drain(&mut self, out: &mut Vec<Action>) {
        if let Some(own) = self.out.own_endpoints.take() {
            let addresses = |list: &[ResolvedEndpoint]| -> Vec<Vec<SocketAddr>> {
                list.iter().map(|e| e.addresses.clone()).collect()
            };
            if addresses(&own) != addresses(&self.own) {
                self.own = own;
                self.own_changed = true;
            }
        }
        for id in self.out.connect.drain(..) {
            if self.subchannels.contains_key(&id) {
                out.push(Action::ConnectSubchannel { id });
            } // coverage: unreachable (a connected id is always in the map)
        }
        for id in self.out.cancel.drain(..) {
            if self.subchannels.contains_key(&id) {
                out.push(Action::StopConnecting { id });
            } // coverage: unreachable (a policy names only the endpoints it was given)
        }
        if std::mem::take(&mut self.out.request_resolution) {
            out.push(Action::RequestResolution);
        }
        if let Some(update) = self.out.state.take() {
            // The same idle or connecting picker wakes nobody.
            let same = Rc::ptr_eq(&update.picker, &self.picker);
            self.state = update.state;
            self.picker = update.picker;
            if !same {
                out.push(Action::Publish);
            }
        }
    }
}

/// Whether `a` and `b` are the same value, or both absent.
pub(super) fn same<T: ?Sized>(a: &Option<Rc<T>>, b: &Option<Rc<T>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Rc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}
