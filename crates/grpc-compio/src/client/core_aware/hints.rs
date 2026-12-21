use super::*;

impl Shared {
    /// Moves the hints calls heard into the cache.
    pub(super) fn learn(&self) {
        let mut hints = self.hints.borrow_mut();
        let steered = self.steered.borrow();
        self.heard.drain_with(|heard| {
            if let Some(core) = heard.hint {
                hints.insert(heard.key, core);
            }
            if let Some(entry) = heard.steered.and_then(|core| steered.get(&core)) {
                entry.to.heard(heard.hint);
            }
        });
    }

    /// The core the cache says owns `key`, counting the read as a use.
    pub(super) fn hinted(&self, key: RouteKey) -> Option<CoreId> {
        self.learn();
        self.hints.borrow_mut().get(key)
    }

    /// The steered connection for a call whose key `core` owns, as far as
    /// the channel knows (`None`: no key, or no hint yet), when one is
    /// ready; `None` sends the call on the ordinary connection.
    ///
    /// Without a ready one, the core's steered channel is asked to connect,
    /// in the background: a steered channel goes idle 30 s after its last
    /// call, and is backed off after a failed dial, as any channel. A core
    /// the server said it doesn't have is used no more; its idle channel
    /// dials again when a call for it comes, at most once per idle timeout,
    /// in case the server has grown.
    pub(super) fn connection(&self, core: Option<CoreId>) -> Option<(CoreId, Channel)> {
        let core = core?;
        if !self.steerable {
            return None;
        }
        let mut steered = self.steered.borrow_mut();
        if !steered.contains_key(&core) && steered.len() >= MAX_STEERED_CORES {
            return None;
        }
        let steered = steered.entry(core).or_insert_with(|| {
            let idle = self.steered_idle.get();
            let to = SteerTo::new(core, idle);
            let endpoint = self.endpoint.clone().idle_timeout(idle).steer(to.clone());
            Steered {
                channel: endpoint.connect_lazy(),
                to,
            }
        });
        if steered.channel.is_connected() {
            return steered
                .to
                .reaches()
                .then(|| (core, steered.channel.clone()));
        }
        // Connects an idle channel; one dialing or backing off goes on.
        steered.channel.state(true);
        None
    }
}

/// Hears a call's `compio-owner-core` hint: in its response headers, or in
/// its Trailers-Only response. Never in trailers that follow headers.
pub(super) struct HintTap {
    pub(super) key: RouteKey,
    /// The core whose steered connection the call went on.
    pub(super) steered: Option<CoreId>,
    pub(super) heard: Rc<Queue<Heard>>,
    pub(super) headers_seen: Cell<bool>,
}

impl HintTap {
    pub(super) fn hear(&self, metadata: &MetadataMap) {
        let hint = metadata
            .get(OWNER_CORE)
            .and_then(|value| parse_owner_core(value.as_encoded_bytes()));
        if hint.is_some() || self.steered.is_some() {
            self.heard.push(Heard {
                key: self.key,
                hint,
                steered: self.steered,
            });
        }
    }
}

impl Tap for HintTap {
    fn on_headers(&self, headers: &MetadataMap) {
        self.headers_seen.set(true);
        self.hear(headers);
    }

    fn on_trailers(&self, trailers: &MetadataMap) {
        if !self.headers_seen.get() {
            self.hear(trailers);
        }
    }
}
