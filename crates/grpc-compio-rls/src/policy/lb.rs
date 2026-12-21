use super::*;

impl RlsLb {
    /// The targets that need a child: those cached answers name, and the
    /// default target.
    pub(super) fn targets(&self) -> HashSet<String> {
        let mut targets: HashSet<String> = self
            .cache
            .targets()
            .into_iter()
            .map(str::to_owned)
            .collect();
        if let Some(default) = &self.config.rls.route_lookup.default_target {
            targets.insert(default.clone());
        }
        targets
    }

    /// Makes a child for every target, and retires the others.
    pub(super) fn sync_children(&mut self, now: Instant, out: &mut Output) {
        let targets = self.targets();
        if let Some(subscriber) = &self.config.subscriber {
            for target in &targets {
                self.subscriptions
                    .entry(target.clone())
                    .or_insert_with(|| subscriber.subscribe(target));
            }
            self.subscriptions
                .retain(|target, _| targets.contains(target));
        }
        for target in &targets {
            if self.children.is_active(target) || self.child_errors.contains_key(target) {
                continue;
            }
            self.start_child(target, now, out);
        }
        let gone: Vec<Rc<str>> = self
            .children
            .names()
            .filter(|name| !targets.contains(&***name) && self.children.is_active(name))
            .cloned()
            .collect();
        for name in gone {
            self.children.deactivate(&name, now);
        }
        self.child_errors
            .retain(|target, _| targets.contains(target));
    }

    pub(super) fn start_child(&mut self, target: &str, now: Instant, out: &mut Output) {
        match self.config.child(target) {
            Ok(child) => {
                let name: Rc<str> = Rc::from(target);
                self.children.reactivate(&name);
                self.children.update(&name, child, false, now, out);
            }
            Err(status) => {
                self.child_errors.insert(target.to_owned(), status);
            }
        }
    }

    /// Takes what calls and lookups left, and runs the cache.
    pub(super) fn run(&mut self, now: Instant, out: &mut Output) {
        self.last_now = Some(now);
        let needs: Vec<KeyMap> = self.shared.needs.borrow_mut().drain(..).collect();
        for keys in needs {
            if let Some(lookup) = self.cache.request(&keys, now, random()) {
                self.send(lookup);
            }
        }
        let done: Vec<_> = self.shared.done.borrow_mut().drain(..).collect();
        for (keys, result) in done {
            self.cache.response(&keys, result, now, random());
        }
        if self.cache.poll_timeout().is_some_and(|at| at <= now) {
            self.cache.expire(now);
        }
        if self.published != Some(self.cache.generation()) {
            self.sync_children(now, out);
            self.publish(out);
        }
    }

    /// Sends `lookup` on a task of its own.
    pub(super) fn send(&mut self, lookup: Lookup) {
        let target = &self.config.rls.route_lookup.lookup_service;
        if self.lookups.is_none() {
            let uri = if target.contains("://") {
                target.clone()
            } else {
                format!("http://{target}")
            };
            match Endpoint::from_shared(uri) {
                Ok(endpoint) => {
                    self.lookups = Some(RouteLookupServiceClient::new(endpoint.connect_lazy()));
                }
                Err(e) => {
                    let status = Status::unavailable(format!("invalid lookup service: {e}"));
                    self.shared
                        .done
                        .borrow_mut()
                        .push((lookup.keys, Err(status)));
                    return;
                }
            }
        }
        let client = self.lookups.clone().expect("made above");
        let shared = self.shared.clone();
        let timeout = self.config.rls.route_lookup.lookup_service_timeout;
        rt::spawn(async move {
            let reason = match lookup.reason {
                Reason::Miss => PbReason::Miss,
                Reason::Stale => PbReason::Stale,
            };
            let mut request = Request::new(RouteLookupRequest {
                target_type: "grpc".to_owned(),
                reason: reason as i32,
                stale_header_data: lookup.stale_header_data,
                key_map: lookup.keys.clone().into_iter().collect(),
                extensions: Vec::new(),
            });
            request.set_timeout(timeout);
            let result = client.route_lookup(request).await.map(|response| {
                let response = response.into_inner();
                Answer {
                    targets: response.targets,
                    header_data: response.header_data,
                }
            });
            shared.answer(lookup.keys, result);
        })
        .detach();
    }

    /// Publishes the picker of the cache and children as they are.
    pub(super) fn publish(&mut self, out: &mut Output) {
        self.published = Some(self.cache.generation());
        let mut children = HashMap::new();
        let (mut ready, mut connecting) = (false, false);
        let mut failure = None;
        for name in self.children.names() {
            if !self.children.is_active(name) {
                continue;
            }
            if let Some(update) = self.children.state(name) {
                match &update.state {
                    SubchannelState::Ready => ready = true,
                    SubchannelState::TransientFailure(status) => {
                        failure.get_or_insert_with(|| status.clone());
                    }
                    // Idle, Connecting, and any state added later.
                    _ => connecting = true,
                }
                children.insert(name.to_string(), update.clone());
            } // coverage: unreachable (every child has a state)
        }
        // Calls with keys not looked up yet still need the picker, so it
        // is published in every state.
        let state = if ready {
            SubchannelState::Ready
        } else if connecting || failure.is_none() {
            SubchannelState::Connecting
        } else {
            SubchannelState::TransientFailure(failure.expect("checked"))
        };
        let picker = RlsPicker {
            config: self.config.clone(),
            entries: self.cache.views(),
            children,
            child_errors: self.child_errors.clone(),
            shared: self.shared.clone(),
        };
        out.publish(state, Rc::new(picker));
    }
}

impl LoadBalancer for RlsLb {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        if config.rls.route_lookup != self.config.rls.route_lookup {
            self.cache = cache_for(&config.rls);
            self.lookups = None;
        }
        self.config = config;
        self.children.set_attributes(update.attributes);
        self.children.set_endpoints(update.endpoints);
        // Every child takes the new endpoints, and the new config if it
        // changed.
        self.child_errors.clear();
        let targets = self.targets();
        for target in &targets {
            self.start_child(target, now, out);
        }
        self.sync_children(now, out);
        self.run(now, out);
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        if !self.children.endpoint_state(id, state, now, out).is_empty() {
            self.publish(out);
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        if !self.children.load_report(id, report, now, out).is_empty() {
            self.publish(out);
        }
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        let names: Vec<Rc<str>> = self.children.names().cloned().collect();
        let mut changed = false;
        for name in names {
            changed |= self.children.exit_idle(&name, now, out);
        }
        self.run(now, out);
        if changed {
            self.publish(out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        let changed = !self.children.timer(now, out).is_empty();
        self.run(now, out);
        if changed {
            self.publish(out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        // Needs and answers waiting: due now.
        let poll = self.last_now.filter(|_| self.shared.pending());
        [
            poll,
            self.cache.poll_timeout(),
            self.children.poll_timeout(),
        ]
        .into_iter()
        .flatten()
        .min()
    }
}

/// Routes each call by its cache entry.
pub(super) struct RlsPicker {
    pub(super) config: Config,
    pub(super) entries: HashMap<KeyMap, EntryView>,
    pub(super) children: HashMap<String, PickerUpdate>,
    pub(super) child_errors: HashMap<String, Status>,
    pub(super) shared: Rc<Shared>,
}

impl RlsPicker {
    /// The pick of the first target whose child isn't failing, or of the
    /// first target.
    pub(super) fn pick_targets(
        &self,
        targets: &[String],
        call: &PickArgs<'_>,
    ) -> Option<PickResult> {
        let usable = targets.iter().find(|t| {
            self.children
                .get(*t)
                .is_some_and(|c| !matches!(c.state, SubchannelState::TransientFailure(_)))
        });
        let target = usable.or_else(|| targets.first())?;
        if let Some(status) = self.child_errors.get(target) {
            return Some(PickResult::Fail(status.clone()));
        }
        // A child not made yet: the next picker has it.
        Some(match self.children.get(target) {
            Some(child) => child.picker.pick(call),
            None => PickResult::Queue, // coverage: unreachable (the picker is replaced whenever a target gets a child)
        })
    }

    /// The default target's pick, or `status` when there is none.
    pub(super) fn fallback(&self, status: Status, call: &PickArgs<'_>) -> PickResult {
        match &self.config.rls.route_lookup.default_target {
            Some(default) => self
                .pick_targets(std::slice::from_ref(default), call)
                .unwrap_or(PickResult::Fail(status)),
            None => PickResult::Fail(status),
        }
    }
}

impl EndpointPicker for RlsPicker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let keys = self.config.rls.route_lookup.key_builders.build(
            call.path,
            &self.config.host,
            call.metadata,
        );
        let now = rt::now();
        let entry = self.entries.get(&keys);
        match decide(entry, now) {
            Pick::Route(answer) => {
                if entry.is_some_and(|e| now >= e.refresh_at) {
                    self.shared.need(keys);
                }
                let picked = self
                    .pick_targets(&answer.targets, call)
                    .unwrap_or_else(|| PickResult::Fail(Status::unavailable("no RLS targets"))); // coverage: unreachable (an answer has at least one target)
                with_header_data(picked, &answer.header_data)
            }
            Pick::Fail(status) => self.fallback(status, call),
            Pick::Wait => {
                self.shared.need(keys);
                PickResult::Queue
            }
        }
    }
}

/// A pick, with the answer's header data for the target when there is any.
pub(super) fn with_header_data(picked: PickResult, header_data: &str) -> PickResult {
    let PickResult::Ready(picked) = picked else {
        return picked;
    };
    if header_data.is_empty() {
        return PickResult::Ready(picked);
    }
    let Ok(value) = header_data.parse::<MetadataValue<Ascii>>() else {
        return PickResult::Ready(picked);
    };
    let mut metadata = MetadataMap::new();
    metadata.insert(crate::RLS_DATA_HEADER, value);
    PickResult::Ready(picked.with_metadata(metadata))
}
