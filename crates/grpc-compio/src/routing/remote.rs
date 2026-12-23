//! [`RemoteTarget`]: a key served by another server, and the redirect that
//! says so.
//!
//! The redirect's wire form, in one place:
//!
//! - a client that follows redirects sends the request header
//!   `grpc-compio-redirect: 1` ([`OPT_IN`]);
//! - a server whose placement answers [`Lookup::Remote`](super::Lookup::Remote)
//!   doesn't run the call and reads none of its body: it ends it with
//!   status `UNAVAILABLE` and the trailers [`TO`] (`host:port`), and,
//!   when known, [`SLOT`] (decimal) and [`RANGE`] (`<lo>..<hi>` or `<lo>..`,
//!   lowercase hexadecimal, half-open).

use http::uri::Authority;

use super::range::KeyRange;
use super::slots::SlotId;
use crate::metadata::{MetadataMap, MetadataValue};
use crate::{Code, Status};

/// The request header with which a client says it follows redirects.
pub(crate) const OPT_IN: &str = "grpc-compio-redirect";
/// [`OPT_IN`]'s value.
pub(crate) const OPT_IN_YES: &str = "1";
/// The trailer naming the server to go to, `host:port`.
pub(crate) const TO: &str = "grpc-compio-redirect-to";
/// The trailer naming the slot to go to on that server, in decimal.
pub(crate) const SLOT: &str = "grpc-compio-redirect-slot";
/// The trailer naming the keys the redirect covers ([`KeyRange`]).
pub(crate) const RANGE: &str = "grpc-compio-redirect-range";

/// Another server that owns a key: where a
/// [`Placement`](super::Placement) sends a call it doesn't serve
/// ([`Lookup::Remote`](super::Lookup::Remote)).
///
/// The server doesn't run such a call: its handler never runs and none of
/// its request body is read, not even for a router that asked for the first
/// message ([`Route::ReadMessage`](super::Route::ReadMessage) reads it only
/// to route). It ends the call with `UNAVAILABLE` and trailers naming the
/// target, so a client that follows redirects resends the call there, and
/// any client may resend it safely, idempotent or not: it never ran.
/// [`from_status`](Self::from_status) reads the target back from the
/// status.
///
/// The target's own placement checks the key again: a client whose cached
/// range is stale gets another redirect, never a call run by the wrong
/// server.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RemoteTarget {
    addr: Authority,
    slot: Option<SlotId>,
    range: Option<KeyRange>,
}

impl RemoteTarget {
    /// The server at `addr`, `host:port`, the address its clients reach it
    /// on. A target without a port can't be followed: a client reads such
    /// a redirect as a plain `UNAVAILABLE`.
    pub fn new(addr: Authority) -> Self {
        RemoteTarget {
            addr,
            slot: None,
            range: None,
        }
    }

    /// The same target, naming the slot that owns the key on that server.
    #[must_use]
    pub fn with_slot(mut self, slot: SlotId) -> Self {
        self.slot = Some(slot);
        self
    }

    /// The same target, naming the keys it owns along with the call's, so
    /// a client can send their calls straight there.
    #[must_use]
    pub fn with_range(mut self, range: KeyRange) -> Self {
        self.range = Some(range);
        self
    }

    /// The target server's address, `host:port`.
    pub fn addr(&self) -> &Authority {
        &self.addr
    }

    /// The slot that owns the key on the target server, if named.
    pub fn slot(&self) -> Option<SlotId> {
        self.slot
    }

    /// The keys the target owns along with the call's, if named.
    pub fn range(&self) -> Option<KeyRange> {
        self.range
    }

    /// The target a call's status redirects it to: `None` unless the
    /// status is `UNAVAILABLE` with a well-formed redirect in its metadata
    /// (the call's trailers).
    ///
    /// A redirected call never ran on the server that answered, so it is
    /// safe to resend to the target, whatever the method.
    pub fn from_status(status: &Status) -> Option<Self> {
        if status.code() != Code::Unavailable {
            return None;
        }
        Self::from_metadata(status.metadata())
    }

    /// The target that the redirect trailers in `metadata` name; `None`
    /// when they name none, or are malformed (no port, a bad slot or
    /// range).
    ///
    /// Check the call's status too: only an `UNAVAILABLE` call was
    /// redirected ([`from_status`](Self::from_status) does both).
    pub fn from_metadata(metadata: &MetadataMap) -> Option<Self> {
        let text = |name| metadata.get(name).map(|value| value.to_str().ok());
        let addr: Authority = text(TO)??.parse().ok()?;
        addr.port_u16()?;
        let slot = match text(SLOT) {
            None => None,
            Some(slot) => Some(SlotId::new(slot?.parse().ok()?)),
        };
        let range = match text(RANGE) {
            None => None,
            Some(range) => Some(KeyRange::from_wire(range?)?),
        };
        Some(RemoteTarget { addr, slot, range })
    }

    /// The status that redirects a call to this target.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) fn to_status(&self) -> Status {
        let mut metadata = MetadataMap::new();
        // An authority, a decimal and lowercase hexadecimal are all
        // visible ASCII, which every header value may hold.
        let mut put = |name, value: String| {
            let value = MetadataValue::try_from(value).expect("visible ASCII is a valid value");
            metadata.insert(name, value);
        };
        put(TO, self.addr.to_string());
        if let Some(slot) = self.slot {
            put(SLOT, slot.to_string());
        }
        if let Some(range) = self.range {
            put(RANGE, range.to_wire());
        }
        let message = format!("the call's key is served by {}: redirected", self.addr);
        Status::with_metadata(Code::Unavailable, message, metadata)
    }
}

/// Whether a call's request `headers` say its client follows redirects
/// ([`OPT_IN`]).
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub(crate) fn follows_redirects(headers: &http::HeaderMap) -> bool {
    opts_in(headers.get(OPT_IN).map(http::HeaderValue::as_bytes))
}

/// Whether `value`, an [`OPT_IN`] header's, says the client follows
/// redirects.
pub(crate) fn opts_in(value: Option<&[u8]>) -> bool {
    value == Some(OPT_IN_YES.as_bytes())
}

#[cfg(test)]
mod tests;
