use super::*;

impl AdsState {
    pub(super) fn started(&self) -> bool {
        self.servers
            .iter()
            .any(|s| !matches!(s.stream, StreamState::Idle))
    }

    /// Adds a watcher for `name`. It is told at once about anything cached.
    pub(crate) fn watch(&mut self, ty: ResourceType, name: &str, id: WatcherId, now: Instant) {
        self.watchers.insert(id, (ty, name.to_owned()));
        let state = self.types.entry(ty).or_default();
        let new_name = !state.resources.contains_key(name);
        let entry = state.resources.entry(name.to_owned()).or_default();
        entry.watchers.push(id);
        // A new watcher hears what the others heard: the resource, then
        // any ambient error (gRFC A88); or the error that stands in for it.
        // An unreachable server is said rather than leaving the watcher
        // waiting (gRFC A57).
        let error = entry
            .error
            .as_ref()
            .map(|e| &e.error)
            .or(self.servers[self.active].last_error.as_ref());
        if let Some((res, _)) = &entry.cached {
            self.actions.push(Action::Notify {
                watcher: id,
                event: Event::Resource(res.clone()),
            });
            if let Some(error) = error {
                self.actions.push(Action::Notify {
                    watcher: id,
                    event: Event::Ambient(error.clone()),
                });
            }
        } else if let Some(error) = error {
            self.actions.push(Action::Notify {
                watcher: id,
                event: Event::Error(error.clone()),
            });
        }
        if new_name {
            if !self.started() {
                self.start_stream(0, now);
            } else {
                // Every connected server hears it; servers backing off hear
                // it when they reconnect.
                for i in 0..self.servers.len() {
                    if self.servers[i].is_open() {
                        self.send_request(i, ty, now);
                    }
                }
            }
        }
    }

    /// Removes a watcher. The last watcher of a name unsubscribes it.
    pub(crate) fn unwatch(&mut self, id: WatcherId, now: Instant) {
        let Some((ty, name)) = self.watchers.remove(&id) else {
            return;
        };
        let Some(state) = self.types.get_mut(&ty) else {
            return; // coverage: unreachable (a watcher's type entry is never removed)
        };
        let Some(entry) = state.resources.get_mut(&name) else {
            return; // coverage: unreachable (a resource goes only with its last watcher, whose id is already gone)
        };
        entry.watchers.retain(|w| *w != id);
        if entry.watchers.is_empty() {
            state.resources.remove(&name);
            for i in 0..self.servers.len() {
                if self.servers[i].is_open() {
                    self.send_request(i, ty, now);
                }
            }
        }
    }

    /// Every subscribed resource and where it stands.
    pub(crate) fn dump(&self) -> Vec<ResourceDump> {
        let mut out = Vec::new();
        for (ty, state) in &self.types {
            for (name, e) in &state.resources {
                let status = match (&e.error, &e.cached) {
                    (Some(error), _) => match error.state {
                        ErrorState::DoesNotExist => ResourceStatus::DoesNotExist,
                        ErrorState::Nacked => ResourceStatus::Nacked,
                        ErrorState::ReceivedError => ResourceStatus::ReceivedError,
                        ErrorState::Timeout => ResourceStatus::Timeout,
                    },
                    (None, Some(_)) => ResourceStatus::Acked,
                    (None, None) => ResourceStatus::Requested,
                };
                out.push(ResourceDump {
                    resource_type: *ty,
                    name: name.clone(),
                    version: e.version.clone(),
                    status,
                    raw: e.cached.as_ref().map(|(_, b)| b.clone()),
                    nack: e
                        .error
                        .as_ref()
                        .map(|error| (error.error.message().to_owned(), error.version.clone())),
                });
            }
        }
        out
    }

    /// The number of subscribed resources by authority, cache state and
    /// type, as gRFC A78's `grpc.xds_client.resources` counts them. The
    /// authority of a name that isn't an `xdstp:` name is `#old`.
    pub(crate) fn resource_counts(&self) -> BTreeMap<(String, &'static str, ResourceType), i64> {
        let mut out = BTreeMap::new();
        for (ty, state) in &self.types {
            for (name, e) in &state.resources {
                let authority = match name.strip_prefix("xdstp://") {
                    Some(rest) => rest.split('/').next().unwrap_or_default(),
                    None => "#old",
                };
                let cached = e.cached.is_some();
                let cache_state = match (e.error.as_ref().map(|e| e.state), cached) {
                    (Some(ErrorState::Nacked), true) => "nacked_but_cached",
                    (Some(ErrorState::Nacked), false) => "nacked",
                    (Some(ErrorState::DoesNotExist), true) => "does_not_exist_but_cached",
                    (Some(ErrorState::DoesNotExist), false) => "does_not_exist",
                    (Some(ErrorState::ReceivedError), true) => "received_error_but_cached",
                    (Some(ErrorState::ReceivedError), false) => "received_error",
                    (Some(ErrorState::Timeout), _) => "timeout",
                    (None, true) => "acked",
                    (None, false) => "requested",
                };
                *out.entry((authority.to_owned(), cache_state, *ty))
                    .or_default() += 1;
            }
        }
        out
    }
}
