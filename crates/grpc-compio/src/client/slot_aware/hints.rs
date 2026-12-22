use super::*;

impl Shared {
    /// Moves the hints calls heard into the cache.
    pub(super) fn learn(&self) {
        let mut hints = self.hints.borrow_mut();
        let steered = self.steered.borrow();
        self.heard.drain_with(|heard| {
            if let Some(slot) = heard.hint {
                hints.insert(heard.key, slot);
            }
            if let Some(entry) = heard.steered.and_then(|slot| steered.get(&slot)) {
                entry.to.heard(heard.hint);
            }
        });
    }

    /// The slot the cache says owns `key`, counting the read as a use.
    pub(super) fn hinted(&self, key: RouteKey) -> Option<SlotId> {
        self.learn();
        self.hints.borrow_mut().get(key)
    }

    /// The steered connection for a call whose key `slot` owns, as far as
    /// the channel knows (`None`: no key, or no hint yet), when one is
    /// ready; `None` sends the call on the ordinary connection.
    ///
    /// Without a ready one, the slot's steered channel is asked to connect,
    /// in the background: a steered channel goes idle 30 s after its last
    /// call, and is backed off after a failed dial, as any channel. A slot
    /// the server said it doesn't have is used no more; its idle channel
    /// dials again when a call for it comes, at most once per idle timeout,
    /// in case the server has grown.
    pub(super) fn connection(&self, slot: Option<SlotId>) -> Option<(SlotId, Channel)> {
        let slot = slot?;
        if !self.steerable {
            return None;
        }
        let mut steered = self.steered.borrow_mut();
        if !steered.contains_key(&slot) && steered.len() >= MAX_STEERED_SLOTS {
            return None;
        }
        let steered = steered.entry(slot).or_insert_with(|| {
            let idle = self.steered_idle.get();
            let to = SteerTo::new(slot, idle);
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
                .then(|| (slot, steered.channel.clone()));
        }
        // Connects an idle channel; one dialing or backing off goes on.
        steered.channel.state(true);
        None
    }
}

/// Hears a call's `compio-owner-slot` hint: in its response headers, or in
/// its Trailers-Only response. Never in trailers that follow headers.
pub(super) struct HintTap {
    pub(super) key: RouteKey,
    /// The slot whose steered connection the call went on.
    pub(super) steered: Option<SlotId>,
    pub(super) heard: Rc<Queue<Heard>>,
    pub(super) headers_seen: Cell<bool>,
}

impl HintTap {
    pub(super) fn hear(&self, metadata: &MetadataMap) {
        let hint = metadata
            .get(OWNER_SLOT)
            .and_then(|value| parse_owner_slot(value.as_encoded_bytes()));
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
