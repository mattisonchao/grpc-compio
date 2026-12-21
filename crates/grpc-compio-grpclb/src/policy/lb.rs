use super::*;

impl GrpclbLb {
    /// Starts a balancer call on a new channel to the balancers, if there
    /// are any, ending the last one.
    pub(super) fn restart_balancer(&mut self) {
        self.generation += 1;
        self.task = None;
        self.seen_list = false;
        if self.balancers.is_empty() {
            return;
        }
        let call = balancer::Call {
            channel: self.config.policy.balancer_channel(&self.balancers),
            service_name: self.config.service_name().to_owned(),
            timeout: self.config.policy.call_timeout,
            stats: self.stats.clone(),
            inbox: self.inbox.clone(),
            generation: self.generation,
        };
        self.task = Some(rt::spawn(balancer::run(call)));
    }

    /// Asks for the backends of the server list and the cached ones as own
    /// endpoints, when that changes what was asked. Returns whether it did:
    /// the channel then names them in an update.
    pub(super) fn ask(&mut self, now: Instant, out: &mut Output) -> bool {
        let mut wanted: Vec<SocketAddr> = Vec::new();
        for server in self.servers.iter().flatten() {
            if !server.drop
                && let Some(address) = address_of(server)
                && !wanted.contains(&address)
            {
                wanted.push(address);
            }
        }
        let until = now + self.config.policy.subchannel_cache_interval;
        for gone in self.asked.iter().filter(|a| !wanted.contains(a)) {
            if !self.cached.iter().any(|(a, _)| a == gone) {
                self.cached.push((*gone, until));
            }
        }
        self.cached
            .retain(|(a, at)| !wanted.contains(a) && *at > now);
        let mut asked = wanted;
        asked.extend(self.cached.iter().map(|(a, _)| *a));
        if asked == self.asked {
            return false;
        }
        out.own_endpoints(asked.iter().map(|a| ResolvedEndpoint::new([*a])).collect());
        self.asked = asked;
        true
    }

    /// The server list as entries over the channel's endpoints. Backends
    /// the channel hasn't named yet are left out until it does.
    pub(super) fn rebuild_list(&mut self) {
        let ids: HashMap<SocketAddr, EndpointId> = self
            .own
            .iter()
            .filter_map(|e| e.addresses.first().map(|a| (*a, e.id)))
            .collect();
        let entries = self
            .servers
            .iter()
            .flatten()
            .filter_map(|server| {
                let token: Rc<str> = server.load_balance_token.as_str().into();
                if server.drop {
                    return Some(Entry::Drop(token));
                }
                let endpoint = *ids.get(&address_of(server)?)?;
                Some(Entry::Backend { endpoint, token })
            })
            .collect();
        self.list = Rc::new(ServerList::new(entries));
    }

    /// Gives the child its endpoints: the resolver's in fallback, the
    /// server list's otherwise. Before either, it has none yet.
    pub(super) fn update_child(&mut self, now: Instant) {
        let endpoints = if self.fallback {
            self.resolver.clone()
        } else if self.servers.is_some() {
            let by_id: HashMap<EndpointId, &EndpointState> =
                self.own.iter().map(|e| (e.id, e)).collect();
            Ok(self
                .list
                .backends()
                .into_iter()
                .filter_map(|id| by_id.get(&id).map(|e| (*e).clone()))
                .collect())
        } else {
            return;
        };
        let update = Update::new(endpoints, self.config.child.clone());
        // A child that can't use the update publishes why.
        let _ = self.child.update(update, now, &mut self.scratch);
    }

    /// Moves the child's outputs into `out`, and publishes the policy's
    /// picker; falls back when the child fails and the balancer gives no
    /// list.
    pub(super) fn publish(&mut self, now: Instant, out: &mut Output) {
        if let Some(state) = out.absorb(&mut self.scratch, false) {
            self.child_state = Some(state);
        }
        let failing = matches!(
            self.child_state.as_ref().map(|s| &s.state),
            Some(SubchannelState::TransientFailure(_))
        );
        // gRPC C++: backends that all fail while the balancer call has no
        // list (it ended, or is starting again) mean falling back.
        if failing && !self.fallback && !self.seen_list && self.servers.is_some() {
            self.enter_fallback(now, out);
            return;
        }
        // Before a list or fallback, or before the child spoke: connecting.
        let child = match self.child_state.clone() {
            Some(child) if self.fallback || self.servers.is_some() => child,
            _ => {
                out.publish_fixed(SubchannelState::Connecting);
                return;
            }
        };
        if self.fallback {
            out.publish(child.state, child.picker);
            return;
        }
        let picker = GrpclbPicker {
            list: self.list.clone(),
            child: child.picker,
            mode: self.config.parsed.child_policy,
            stats: self.stats.clone(),
        };
        out.publish(child.state, Rc::new(picker));
    }

    pub(super) fn enter_fallback(&mut self, now: Instant, out: &mut Output) {
        self.fallback = true;
        self.fallback_at = None;
        self.child_state = None;
        self.update_child(now);
        self.publish(now, out);
    }

    /// Takes what the balancer said.
    pub(super) fn take_events(&mut self, now: Instant, out: &mut Output) {
        for (generation, event) in self.inbox.take() {
            if generation != self.generation {
                continue;
            }
            match event {
                Event::ServerList(servers) => {
                    self.seen_list = true;
                    self.fallback_at = None;
                    self.fallback = false;
                    self.servers = Some(servers);
                    if self.ask(now, out) {
                        // The channel names the new backends in an update,
                        // which takes the list; calls keep the last picker
                        // until then.
                        continue;
                    }
                    self.rebuild_list();
                    self.child_state = None;
                    self.update_child(now);
                    self.publish(now, out);
                }
                Event::Fallback => {
                    self.fallback_at = None;
                    if !self.fallback {
                        self.enter_fallback(now, out);
                    }
                }
                Event::Ended => {
                    self.seen_list = false;
                    // Before any list, a balancer that fails means falling
                    // back at once.
                    if self.fallback_at.is_some() {
                        self.enter_fallback(now, out);
                    } else {
                        self.publish(now, out);
                    }
                }
            }
        }
    }
}

impl LoadBalancer for GrpclbLb {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        let first = self.last_now.is_none();
        let renamed = config.service_name() != self.config.service_name();
        self.config = config;
        self.last_now = Some(now);
        if first {
            self.fallback_at = Some(now + self.config.policy.fallback_timeout);
        }
        match update.endpoints {
            Ok(list) => self.resolver = Ok(list),
            Err(status) if self.resolver.is_err() => self.resolver = Err(status),
            Err(_) => {}
        }
        self.own = update
            .attributes
            .get::<OwnEndpoints>()
            .map(|own| own.endpoints.clone())
            .unwrap_or_default();
        let balancers = update
            .attributes
            .get::<GrpclbBalancers>()
            .map(|b| b.balancers.clone())
            .unwrap_or_default();
        if balancers != self.balancers || renamed || first {
            self.balancers = balancers;
            self.restart_balancer();
        }
        self.take_events(now, out);
        if self.balancers.is_empty() && !self.fallback {
            // No balancer to ask: the resolver's backends, at once.
            self.enter_fallback(now, out);
            return Ok(());
        }
        self.rebuild_list();
        self.update_child(now);
        self.publish(now, out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.child.endpoint_state(id, state, now, &mut self.scratch);
        if self.scratch.state.is_some() {
            self.publish(now, out);
        } else {
            out.absorb(&mut self.scratch, false);
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        self.child.load_report(id, report, now, &mut self.scratch);
        self.publish(now, out);
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        self.child.exit_idle(now, &mut self.scratch);
        self.publish(now, out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.last_now = Some(now);
        self.take_events(now, out);
        if self.child.poll_timeout().is_some_and(|at| at <= now) {
            self.child.timer(now, &mut self.scratch);
            self.publish(now, out);
        }
        if self.cached.iter().any(|(_, at)| *at <= now) {
            // The channel's update without them follows.
            self.ask(now, out);
        }
        if self.fallback_at.is_some_and(|at| at <= now) {
            self.enter_fallback(now, out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        let events = self.last_now.filter(|_| self.inbox.pending());
        let cache = self.cached.iter().map(|(_, at)| *at).min();
        [events, self.fallback_at, cache, self.child.poll_timeout()]
            .into_iter()
            .flatten()
            .min()
    }
}
