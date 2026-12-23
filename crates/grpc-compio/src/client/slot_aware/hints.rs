//! What calls hear: the `compio-owner-slot` hints, and where a call's key
//! lives.

use std::cell::Cell;

use super::*;
use crate::client::hints::{OWNER_SLOT, parse_owner_slot};
use crate::client::tap::Tap;
use crate::metadata::MetadataMap;

/// What one keyed call heard.
pub(super) struct Heard {
    pub(super) key: RouteKey,
    /// The server it was sent to.
    pub(super) server: ServerId,
    /// The owner slot its response named.
    pub(super) hint: Option<SlotId>,
    /// The slot whose steered connection it went on.
    pub(super) steered: Option<SlotId>,
}

impl Shared {
    /// Moves the hints calls heard into the cache. A hint is the slot on
    /// the server that answered: the one the key's range is placed on now
    /// if a redirect moved the call, else the one it was sent to.
    pub(super) fn learn(&self) {
        let mut hints = self.hints.borrow_mut();
        let ranges = self.ranges.borrow();
        let servers = self.servers.borrow();
        self.heard.drain_with(|heard| {
            if let Some(slot) = heard.hint {
                let server = ranges.peek(heard.key).map_or(heard.server, |p| p.server);
                hints.insert(heard.key, Owner { server, slot });
            }
            if let Some(entry) = heard
                .steered
                .and_then(|slot| servers.steered(heard.server, slot))
            {
                entry.to.heard(heard.hint);
            }
        });
    }

    /// Where a call for `key` goes: the server its range was placed on (a
    /// seed if none), and the slot there, from a hint that server gave or
    /// else from the redirect, counting the reads as uses. Without a key, a
    /// seed and no slot.
    pub(super) fn place(&self, key: Option<RouteKey>) -> (ServerId, Option<SlotId>) {
        self.learn();
        let preferred = self.preferred.get();
        let Some(key) = key else {
            return (preferred, None);
        };
        let placed = self.ranges.borrow_mut().get(key);
        let server = placed.map_or(preferred, |p| p.server);
        let hinted = self
            .hints
            .borrow_mut()
            .get(key)
            .filter(|owner| owner.server == server)
            .map(|owner| owner.slot);
        (server, hinted.or(placed.and_then(|p| p.slot)))
    }
}

/// Hears a call's `compio-owner-slot` hint: in its response headers, or in
/// its Trailers-Only response. Never in trailers that follow headers.
pub(super) struct HintTap {
    pub(super) key: RouteKey,
    pub(super) server: ServerId,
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
                server: self.server,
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
