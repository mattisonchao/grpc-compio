//! [`SlotId`]: a slot's number.

use std::fmt;

/// A slot of `N`, numbered `0..N`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SlotId(u32);

impl SlotId {
    /// The slot numbered `index`.
    pub const fn new(index: u32) -> Self {
        SlotId(index)
    }

    /// This slot's number.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// This slot's number, as an index into a per-slot list.
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

impl From<u32> for SlotId {
    fn from(index: u32) -> Self {
        SlotId(index)
    }
}

impl From<SlotId> for u32 {
    fn from(id: SlotId) -> Self {
        id.0
    }
}

impl fmt::Display for SlotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}
