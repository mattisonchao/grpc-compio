//! How much metadata a call may carry: gRPC C++'s two limits on a received
//! header block, and the limit a peer announces for what it receives.
//!
//! A header block is measured as HTTP/2 measures a header list
//! (`SETTINGS_MAX_HEADER_LIST_SIZE`, RFC 9113 6.5.2): each field's name and
//! value, plus 32 bytes, pseudo-headers included.
//!
//! The hard limit is what a server and a channel announce in their SETTINGS
//! and the most they accept. Over HTTP/2 the calls check it themselves, so a
//! larger header block fails with `RESOURCE_EXHAUSTED` as in gRPC C++; h2
//! keeps to a roomier limit of its own (see [`HeaderLimits::h2_limit`]).
//! Over HTTP/3, h3 enforces it: a server answers a larger request with HTTP
//! 431. Between the soft and the hard limit a received block is
//! refused at random, more often the closer it is to the hard limit, as
//! gRPC C++ does, so a peer finds out it is near the limit before every call
//! fails.

use http::HeaderMap;

use crate::{Code, Status};

/// The soft limit unless set: gRPC C++'s.
const DEFAULT_SOFT: u32 = 8 * 1024;
/// The hard limit unless set: gRPC C++'s, and what gRPC C++ and tonic
/// announce.
const DEFAULT_HARD: u32 = 16 * 1024;

/// HTTP/2's per-field overhead in a header list's size.
const FIELD_OVERHEAD: usize = 32;

/// The received-metadata limits of a server or a channel, as set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct HeaderLimits {
    soft: Option<u32>,
    hard: Option<u32>,
}

impl HeaderLimits {
    pub(crate) fn set_soft(&mut self, soft: Option<u32>) {
        self.soft = soft;
    }

    pub(crate) fn set_hard(&mut self, hard: Option<u32>) {
        self.hard = hard;
    }

    /// The hard limit: as set, or else 16 KiB, raised to 1.25 times a soft
    /// limit set above 12.8 KiB, as gRPC C++ derives it.
    pub(crate) fn hard(&self) -> u32 {
        self.hard.unwrap_or_else(|| match self.soft {
            Some(soft) => DEFAULT_HARD.max(soft.saturating_add(soft / 4)),
            None => DEFAULT_HARD,
        })
    }

    /// The soft limit: as set, or else 8 KiB, raised to 0.8 times a hard
    /// limit set above 10 KiB, as gRPC C++ derives it; never above the hard
    /// limit.
    pub(crate) fn soft(&self) -> u32 {
        let soft = self.soft.unwrap_or_else(|| match self.hard {
            Some(hard) => DEFAULT_SOFT.max((u64::from(hard) * 4 / 5) as u32),
            None => DEFAULT_SOFT,
        });
        soft.min(self.hard())
    }

    /// Checks a received header block of `size` bytes, `what` naming it:
    /// past the hard limit it is refused; past the soft one, refused with a
    /// chance that grows from 0 at the soft limit to 1 at the hard one,
    /// drawn with `random(bound)`, a number below `bound`.
    pub(crate) fn check(
        &self,
        size: usize,
        what: &str,
        random: impl FnOnce(u64) -> u64,
    ) -> Result<(), Status> {
        let (soft, hard) = (self.soft() as usize, self.hard() as usize);
        if size > hard {
            return Err(over(what, size, "hard limit", hard));
        }
        if size > soft && random((hard - soft) as u64) < (size - soft) as u64 {
            return Err(over(what, size, "soft limit", soft));
        }
        Ok(())
    }

    /// The limit h2 itself keeps to, above the hard limit announced: h2
    /// refuses a bigger header block in its own ways (a bare HTTP 431 for a
    /// request, a reset stream or dropped trailer fields for a response),
    /// so calls check the hard limit themselves and h2's only stops abuse.
    /// Past four times this, h2 closes the connection.
    pub(crate) fn h2_limit(&self) -> u32 {
        self.hard().saturating_mul(4)
    }

    /// [`check`](Self::check) with the runtime's random numbers.
    pub(crate) fn check_received(&self, size: usize, what: &str) -> Result<(), Status> {
        self.check(size, what, |bound| crate::rt::random_u64() % bound.max(1))
    }
}

/// Checks a header block of `size` bytes, `what` naming it, about to go to
/// a peer that announced `limit` (if it did): a bigger one fails here
/// rather than at the peer.
pub(crate) fn check_peer_limit(size: usize, limit: Option<u32>, what: &str) -> Result<(), Status> {
    match limit {
        Some(limit) if size > limit as usize => {
            Err(over(what, size, "peer's limit", limit as usize))
        }
        _ => Ok(()),
    }
}

fn over(what: &str, size: usize, which: &str, limit: usize) -> Status {
    Status::new(
        Code::ResourceExhausted,
        format!("{what} of {size} bytes exceeds the {which} of {limit} bytes"),
    )
}

/// The size of one field, as HTTP/2 counts it.
pub(crate) fn field_size(name: &str, value: &[u8]) -> usize {
    name.len() + value.len() + FIELD_OVERHEAD
}

/// The size of `headers`, as HTTP/2 counts it, without pseudo-headers.
pub(crate) fn headers_size(headers: &HeaderMap) -> usize {
    headers
        .iter()
        .map(|(name, value)| field_size(name.as_str(), value.as_bytes()))
        .sum()
}

/// The size of a request head: its pseudo-headers and headers.
pub(crate) fn request_size(head: &http::request::Parts) -> usize {
    let uri = &head.uri;
    let path = uri.path_and_query().map_or("/", |p| p.as_str());
    field_size(":method", head.method.as_str().as_bytes())
        + uri
            .scheme_str()
            .map_or(0, |scheme| field_size(":scheme", scheme.as_bytes()))
        + uri.authority().map_or(0, |authority| {
            field_size(":authority", authority.as_str().as_bytes())
        })
        + field_size(":path", path.as_bytes())
        + headers_size(&head.headers)
}

/// The size of a response head: `:status` and its headers.
pub(crate) fn response_size(headers: &HeaderMap) -> usize {
    field_size(":status", b"200") + headers_size(headers)
}

#[cfg(test)]
mod tests;
