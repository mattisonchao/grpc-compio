//! [`KeyRange`]: a span of route keys, as a redirect names it.

use std::fmt;

use super::route::RouteKey;

/// A half-open span of [`RouteKey`]s, `start..end`, or `start..` to the end
/// of the key space.
///
/// A [`RemoteTarget`](super::RemoteTarget) may name the range its answer
/// covers, so a client that follows the redirect can send later calls for
/// any key in it straight to the target, without asking again.
///
/// Route keys are numbers (`u64`): a hash of a string key, or the number a
/// router chose, so one range of numbers covers a placement that splits
/// either into contiguous spans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyRange {
    start: RouteKey,
    end: Option<RouteKey>,
}

impl KeyRange {
    /// The keys from `start` (included) to `end` (excluded). Empty when
    /// `end` is not past `start`.
    pub const fn new(start: RouteKey, end: RouteKey) -> Self {
        KeyRange {
            start,
            end: Some(end),
        }
    }

    /// The keys from `start` (included) to the end of the key space,
    /// `u64::MAX` included.
    pub const fn from_start(start: RouteKey) -> Self {
        KeyRange { start, end: None }
    }

    /// The first key in the range.
    pub const fn start(&self) -> RouteKey {
        self.start
    }

    /// The first key past the range; `None` when it runs to the end of the
    /// key space.
    pub const fn end(&self) -> Option<RouteKey> {
        self.end
    }

    /// Whether `key` is in the range.
    pub fn contains(&self, key: RouteKey) -> bool {
        key >= self.start && self.end.is_none_or(|end| key < end)
    }

    /// Whether the range holds no key.
    pub fn is_empty(&self) -> bool {
        self.end.is_some_and(|end| end <= self.start)
    }

    /// The range as a redirect carries it: `<start>..<end>`, both lowercase
    /// hexadecimal, or `<start>..` when it runs to the end of the key space.
    pub(crate) fn to_wire(self) -> String {
        WireRange(self).to_string()
    }

    /// Parses [`to_wire`](Self::to_wire)'s form, in either case; `None`
    /// when it isn't one.
    pub(crate) fn from_wire(text: &str) -> Option<Self> {
        let (start, end) = text.split_once("..")?;
        let start = RouteKey::from(parse_hex(start)?);
        match end {
            "" => Some(KeyRange::from_start(start)),
            end => Some(KeyRange::new(start, RouteKey::from(parse_hex(end)?))),
        }
    }
}

/// A non-empty hexadecimal `u64`, without sign or prefix.
fn parse_hex(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(text, 16).ok()
}

/// Writes a [`KeyRange`] in its wire form.
struct WireRange(KeyRange);

impl fmt::Display for WireRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:x}..", self.0.start.get())?;
        match self.0.end {
            Some(end) => write!(f, "{:x}", end.get()),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
