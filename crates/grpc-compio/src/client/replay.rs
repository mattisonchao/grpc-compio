//! The request messages a call keeps so that another attempt can send them
//! again (gRFC A6 "Buffering"), within a per-call and a per-channel limit.
//!
//! A call buffers each request message until it commits to an attempt. If
//! a message would take the call over its own limit, or the channel over
//! the limit shared by its calls, the buffer is dropped and reports the
//! overflow: the call then commits to the attempt it has, since it can no
//! longer replay its request.

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;

use bytes::Bytes;

/// gRPC's default per-call buffer limit: 256 KiB.
pub(crate) const DEFAULT_PER_CALL_LIMIT: usize = 256 * 1024;
/// The default limit for all of a channel's calls together: 16 MiB.
pub(crate) const DEFAULT_PER_CHANNEL_LIMIT: usize = 16 * 1024 * 1024;

/// The bytes buffered by all of one channel's calls, against its limit.
///
/// Calls on the channel's core reserve and release bytes synchronously;
/// nothing is borrowed, so a plain counter is enough.
#[derive(Clone)]
pub(crate) struct BufferPool {
    inner: Rc<PoolInner>,
}

struct PoolInner {
    limit: usize,
    used: Cell<usize>,
}

impl BufferPool {
    pub(crate) fn new(limit: usize) -> Self {
        BufferPool {
            inner: Rc::new(PoolInner {
                limit,
                used: Cell::new(0),
            }),
        }
    }

    /// Takes `bytes` from the pool, if that stays within its limit.
    fn reserve(&self, bytes: usize) -> bool {
        let used = self.inner.used.get();
        match used.checked_add(bytes) {
            Some(total) if total <= self.inner.limit => {
                self.inner.used.set(total);
                true
            }
            _ => false,
        }
    }

    fn release(&self, bytes: usize) {
        let used = self.inner.used.get();
        debug_assert!(bytes <= used, "released more than reserved");
        self.inner.used.set(used.saturating_sub(bytes));
    }

    /// The bytes buffered now by every call on the channel.
    pub(crate) fn used(&self) -> usize {
        self.inner.used.get()
    }
}

impl fmt::Debug for BufferPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferPool")
            .field("used", &self.used())
            .field("limit", &self.inner.limit)
            .finish()
    }
}

/// The buffer was dropped: the call went over a limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Overflow;

/// One call's buffered request: its messages so far (each with whether it
/// is compressed), and whether the request has ended.
pub(crate) struct ReplayBuffer {
    messages: Vec<(Bytes, bool)>,
    /// What the messages count against the limits: each with its 5-byte
    /// prefix, so many empty messages fill the buffer too.
    bytes: usize,
    limit: usize,
    pool: BufferPool,
    closed: bool,
    /// The buffer went over a limit and holds nothing any more.
    overflowed: bool,
}

impl ReplayBuffer {
    pub(crate) fn new(limit: usize, pool: BufferPool) -> Self {
        ReplayBuffer {
            messages: Vec::new(),
            bytes: 0,
            limit,
            pool,
            closed: false,
            overflowed: false,
        }
    }

    /// Keeps `message` for replay. Over a limit, drops everything kept and
    /// reports [`Overflow`] (once; later pushes are ignored).
    pub(crate) fn push(&mut self, message: &Bytes, compressed: bool) -> Result<(), Overflow> {
        if self.overflowed {
            return Ok(());
        }
        let size = crate::codec::HEADER_SIZE + message.len();
        let within_call = self
            .bytes
            .checked_add(size)
            .is_some_and(|total| total <= self.limit);
        if !within_call || !self.pool.reserve(size) {
            self.clear();
            self.overflowed = true;
            return Err(Overflow);
        }
        self.bytes += size;
        self.messages.push((message.clone(), compressed));
        Ok(())
    }

    /// The request has ended: a replay ends it too.
    pub(crate) fn close(&mut self) {
        self.closed = true;
    }

    /// The messages to replay, in order.
    pub(crate) fn messages(&self) -> &[(Bytes, bool)] {
        &self.messages
    }

    /// Whether the request has ended.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    /// Whether the buffer went over a limit.
    #[cfg(test)]
    pub(crate) fn overflowed(&self) -> bool {
        self.overflowed
    }

    /// Frees the buffer: the call has committed.
    pub(crate) fn clear(&mut self) {
        self.pool.release(self.bytes);
        self.bytes = 0;
        self.messages = Vec::new();
    }
}

impl Drop for ReplayBuffer {
    fn drop(&mut self) {
        self.pool.release(self.bytes);
    }
}

impl fmt::Debug for ReplayBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplayBuffer")
            .field("messages", &self.messages.len())
            .field("bytes", &self.bytes)
            .field("closed", &self.closed)
            .field("overflowed", &self.overflowed)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX: usize = crate::codec::HEADER_SIZE;

    fn msg(len: usize) -> Bytes {
        Bytes::from(vec![7; len])
    }

    #[test]
    fn keeps_messages_in_order_until_cleared() {
        let pool = BufferPool::new(1000);
        let mut b = ReplayBuffer::new(500, pool.clone());
        b.push(&msg(10), false).unwrap();
        b.push(&msg(20), true).unwrap();
        b.close();
        assert_eq!(
            b.messages()
                .iter()
                .map(|(m, c)| (m.len(), *c))
                .collect::<Vec<_>>(),
            [(10, false), (20, true)]
        );
        assert!(b.is_closed() && !b.overflowed());
        assert_eq!(pool.used(), 30 + 2 * PREFIX);
        b.clear();
        assert_eq!(pool.used(), 0);
        assert!(b.messages().is_empty());
        assert!(b.is_closed(), "the end of the request stays known");
    }

    #[test]
    fn the_call_limit_counts_prefixes() {
        let pool = BufferPool::new(10_000);
        // Two empty messages fit in 10 bytes; a third doesn't.
        let mut b = ReplayBuffer::new(2 * PREFIX, pool.clone());
        b.push(&msg(0), false).unwrap();
        b.push(&msg(0), false).unwrap();
        assert_eq!(b.push(&msg(0), false), Err(Overflow));
        assert!(b.overflowed());
        assert!(b.messages().is_empty());
        assert_eq!(pool.used(), 0, "everything given back");
        // Later pushes are ignored.
        assert_eq!(b.push(&msg(0), false), Ok(()));
        assert!(b.messages().is_empty());
    }

    #[test]
    fn the_channel_limit_is_shared() {
        let pool = BufferPool::new(2 * (100 + PREFIX));
        let mut a = ReplayBuffer::new(1000, pool.clone());
        let mut b = ReplayBuffer::new(1000, pool.clone());
        a.push(&msg(100), false).unwrap();
        b.push(&msg(100), false).unwrap();
        // Within b's own limit, but over the channel's.
        assert_eq!(b.push(&msg(1), false), Err(Overflow));
        assert_eq!(pool.used(), 100 + PREFIX, "b gave its bytes back");
        // Room again for another call.
        let mut c = ReplayBuffer::new(1000, pool.clone());
        c.push(&msg(100), false).unwrap();
        drop(a);
        drop(c);
        assert_eq!(pool.used(), 0, "dropping a buffer gives its bytes back");
        assert!(format!("{pool:?}").contains("limit"));
        assert!(format!("{b:?}").contains("overflowed: true"));
    }
}
