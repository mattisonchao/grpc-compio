use super::*;

impl AdsState {
    /// The next time [`on_timer`](Self::on_timer) must run.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        let backoff = self
            .servers
            .iter()
            .filter_map(|s| match s.stream {
                StreamState::Backoff { until } => Some(until),
                _ => None,
            })
            .min();
        // Timers only run while the server in use is connected.
        let dne = if self.servers[self.active].is_connected() {
            self.types
                .values()
                .flat_map(|t| t.resources.values())
                .filter_map(|e| e.dne_deadline)
                .min()
        } else {
            None
        };
        [backoff, dne].into_iter().flatten().min()
    }

    pub(super) fn server_of(&self, generation: u64) -> Option<ServerIndex> {
        self.servers.iter().position(
            |s| matches!(s.stream, StreamState::Open { generation: g, .. } if g == generation),
        )
    }

    /// The stream of `generation` reached the server: the channel connected
    /// and the call started sending its requests. The does-not-exist timers
    /// of the server in use start now (gRFC A57).
    pub(crate) fn on_stream_connected(&mut self, generation: u64, now: Instant) {
        let Some(server) = self.server_of(generation) else {
            return;
        };
        self.mark_connected(server, now);
    }

    pub(super) fn mark_connected(&mut self, server: ServerIndex, now: Instant) {
        if let StreamState::Open { connected, .. } = &mut self.servers[server].stream {
            if *connected {
                return;
            }
            *connected = true;
        } // coverage: unreachable (mark_connected runs only for a server with an open stream)
        if server == self.active {
            self.start_timers(now);
        }
    }

    /// Starts the does-not-exist timers of resources that have neither data
    /// nor an answer, and no timer yet.
    pub(super) fn start_timers(&mut self, now: Instant) {
        let timeout = self.resource_timeout();
        for entry in self
            .types
            .values_mut()
            .flat_map(|t| t.resources.values_mut())
        {
            if entry.waiting() && entry.dne_deadline.is_none() {
                entry.dne_deadline = Some(now + timeout);
            }
        }
    }

    /// Reports whether `server` has a working stream, when that changed.
    pub(super) fn set_healthy(&mut self, server: ServerIndex, healthy: bool) {
        let s = &mut self.servers[server];
        if s.healthy != Some(healthy) {
            s.healthy = Some(healthy);
            self.actions.push(Action::Connected {
                server,
                connected: healthy,
            });
        }
    }

    /// Whether a subscribed resource has neither data nor an answer.
    pub(super) fn missing_data(&self) -> bool {
        self.types
            .values()
            .flat_map(|t| t.resources.values())
            .any(|e| {
                e.cached.is_none()
                    && !e
                        .error
                        .as_ref()
                        .is_some_and(|e| e.state == ErrorState::DoesNotExist)
            })
    }

    /// The stream of `generation` ended, with `reason`. `random` (any
    /// `u64`) jitters the backoff.
    pub(crate) fn on_stream_closed(
        &mut self,
        generation: u64,
        reason: &str,
        now: Instant,
        random: u64,
    ) {
        let Some(server) = self.server_of(generation) else {
            return;
        };
        let got_response = matches!(
            self.servers[server].stream,
            StreamState::Open {
                got_response: true,
                ..
            }
        );
        for (_, nonce) in self.servers[server].versions.values_mut() {
            nonce.clear();
        }
        if server == self.active {
            // Timers only run while the server in use is up; the next
            // stream starts them again for resources still without data.
            for entry in self
                .types
                .values_mut()
                .flat_map(|t| t.resources.values_mut())
            {
                entry.dne_deadline = None;
            }
        }
        if got_response {
            // Not an error: servers end streams in normal operation (to
            // rebalance, or at a maximum connection age). Try again
            // straight away (gRFC A57).
            self.servers[server].backoff_next = self.config.backoff.initial;
            self.start_stream(server, now);
            return;
        }
        // It never answered: a transient error, which every watcher hears:
        // an ambient one for those with data, which keep using it (gRFC
        // A88).
        let error = XdsError::new(Code::Unavailable, format!("xDS stream failed: {reason}"));
        self.servers[server].last_error = Some(error.clone());
        if server == self.active {
            let ambient = Event::Ambient(error.clone());
            let failed = Event::Error(error);
            for entry in self.types.values().flat_map(|t| t.resources.values()) {
                let event = if entry.cached.is_some() {
                    &ambient
                } else {
                    &failed
                };
                entry.notify(event, &mut self.actions);
            }
        }
        self.set_healthy(server, false);
        let delay = self.next_backoff(server, random);
        self.servers[server].stream = StreamState::Backoff { until: now + delay };
        // It never answered: fall back to the next server if some resource
        // still has no data (gRFC A71).
        if server == self.active && server + 1 < self.servers.len() && self.missing_data() {
            self.active = server + 1;
            if matches!(self.servers[self.active].stream, StreamState::Idle) {
                self.start_stream(self.active, now);
            } // coverage: unreachable (servers after the active one are always idle)
        }
    }

    /// Runs what is due at `now`: reconnects and does-not-exist timers.
    pub(crate) fn on_timer(&mut self, now: Instant) {
        for i in 0..self.servers.len() {
            if let StreamState::Backoff { until } = self.servers[i].stream
                && until <= now
            {
                self.start_stream(i, now);
            }
        }
        if !self.servers[self.active].is_connected() {
            return;
        }
        // The timer fires only for resources with no data, so watchers hear
        // an error either way; what it means depends on the server (gRFC
        // A88).
        let (state, code, what) = if self.policy(self.active).resource_timer_is_transient {
            (
                ErrorState::Timeout,
                Code::Unavailable,
                "did not arrive in time",
            )
        } else {
            (ErrorState::DoesNotExist, Code::NotFound, "does not exist")
        };
        for (ty, resources) in self.types.iter_mut() {
            for (name, entry) in resources.resources.iter_mut() {
                if entry.dne_deadline.is_some_and(|d| d <= now) {
                    entry.data_error(
                        state,
                        XdsError::new(code, format!("{ty} resource {name:?} {what}")),
                        String::new(),
                        false,
                        &mut self.actions,
                    );
                }
            }
        }
    }

    /// How long a subscribed resource may stay unanswered: twice as long
    /// when the server reports missing resources itself (gRFC A88).
    pub(super) fn resource_timeout(&self) -> Duration {
        let timeout = self.config.does_not_exist_timeout;
        if self.policy(self.active).resource_timer_is_transient {
            timeout * 2
        } else {
            timeout
        }
    }

    /// How `server` handles data errors.
    pub(super) fn policy(&self, server: ServerIndex) -> DataErrorPolicy {
        self.config
            .data_errors
            .get(server)
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn next_backoff(&mut self, server: ServerIndex, random: u64) -> Duration {
        let b = self.config.backoff;
        let s = &mut self.servers[server];
        let base = s.backoff_next;
        s.backoff_next = base.mul_f64(b.multiplier).min(b.max);
        // A factor in [1 - jitter, 1 + jitter].
        let unit = (random >> 11) as f64 / (1u64 << 53) as f64;
        base.mul_f64(1.0 + b.jitter * (2.0 * unit - 1.0))
    }

    pub(super) fn start_stream(&mut self, server: ServerIndex, now: Instant) {
        if self.servers[server].healthy.is_none() {
            self.set_healthy(server, true);
        }
        self.generation += 1;
        let s = &mut self.servers[server];
        s.stream = StreamState::Open {
            generation: self.generation,
            connected: false,
            got_response: false,
        };
        s.node_sent = false;
        self.actions.push(Action::StartStream {
            server,
            generation: self.generation,
        });
        let types: Vec<_> = self
            .types
            .iter()
            .filter(|(_, s)| !s.resources.is_empty())
            .map(|(t, _)| *t)
            .collect();
        for ty in types {
            self.send_request(server, ty, now);
        }
    }

    /// Sends the current subscription of `ty` to `server`; on the server in
    /// use, if its stream reached the server, starts the timers of names
    /// that have no answer yet. (Otherwise they start once it does.)
    pub(super) fn send_request(&mut self, server: ServerIndex, ty: ResourceType, now: Instant) {
        let timeout = self.resource_timeout();
        let connected = self.servers[server].is_connected();
        let state = self.types.entry(ty).or_default();
        if server == self.active && connected {
            for entry in state.resources.values_mut() {
                if entry.waiting() && entry.dne_deadline.is_none() {
                    entry.dne_deadline = Some(now + timeout);
                }
            }
        }
        let names = state.resources.keys().cloned().collect();
        let (version, nonce) = self.servers[server]
            .versions
            .get(&ty)
            .cloned()
            .unwrap_or_default();
        self.push_request(server, ty, names, version, nonce, None);
    }

    pub(super) fn push_request(
        &mut self,
        server: ServerIndex,
        ty: ResourceType,
        resource_names: Vec<String>,
        version_info: String,
        response_nonce: String,
        error_detail: Option<RpcStatus>,
    ) {
        let s = &mut self.servers[server];
        let node = if s.node_sent {
            None
        } else {
            s.node_sent = true;
            Some(self.config.node.clone())
        };
        self.actions.push(Action::Send {
            server,
            request: Box::new(DiscoveryRequest {
                version_info,
                node,
                resource_names,
                type_url: ty.type_url().to_owned(),
                response_nonce,
                error_detail,
                ..Default::default()
            }),
        });
    }
}
