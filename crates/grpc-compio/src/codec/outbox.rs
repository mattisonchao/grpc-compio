//! The messages a call has sent and its transport hasn't taken yet.
//!
//! Small messages are copied, with their prefixes, into a shared batch
//! buffer, so a run of them goes out as one piece of data (one DATA frame)
//! and holds one allocation. A large message keeps its own buffer and goes
//! out without a copy. The sender waits once [`QUEUE_LIMIT`] bytes are
//! queued, and the queue goes to the transport only as the transport has
//! room, so a stream holds at most about `QUEUE_LIMIT` bytes plus one message
//! here, and what the transport lets it queue (HTTP/2 window, capped by h2's
//! send buffer).

use std::collections::VecDeque;

use bytes::{Bytes, BytesMut};

use super::framing::{Chunk, PREFIX_LEN, message_prefix};
use crate::Status;

/// The queued bytes at which a sender waits for the transport.
pub(crate) const QUEUE_LIMIT: usize = 32 * 1024;

/// The longest message copied into a batch; a longer one is sent from its
/// own buffer.
const COPY_LIMIT: usize = 4 * 1024;

/// The size of a new batch buffer.
const BATCH_CAPACITY: usize = 8 * 1024;

/// Framed messages waiting for the transport, in order.
#[derive(Debug, Default)]
pub(crate) struct Outbox {
    /// Pieces ready to go: closed batches and large messages.
    ready: VecDeque<Chunk>,
    /// Small messages after the last piece in `ready`.
    batch: BytesMut,
    /// The bytes in `ready` and `batch`.
    queued: usize,
}

impl Outbox {
    /// Whether a sender should wait for the transport before adding more.
    pub(crate) fn is_full(&self) -> bool {
        self.queued >= QUEUE_LIMIT
    }

    #[cfg(any(feature = "server", test))]
    pub(crate) fn is_empty(&self) -> bool {
        self.queued == 0
    }

    /// The bytes queued, with their prefixes.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        self.queued
    }

    /// Queues `message` after its prefix, with the compressed flag if
    /// `compressed`. Fails as [`message_prefix`] does for a message that is
    /// too long.
    pub(crate) fn push(&mut self, message: Bytes, compressed: bool) -> Result<(), Status> {
        let mut prefix = message_prefix(message.len())?;
        prefix[0] = u8::from(compressed);
        let len = PREFIX_LEN + message.len();
        if message.len() <= COPY_LIMIT {
            if self.batch.capacity() - self.batch.len() < len {
                self.batch.reserve(len.max(BATCH_CAPACITY));
            }
            self.batch.extend_from_slice(&prefix);
            self.batch.extend_from_slice(&message);
        } else {
            self.close_batch();
            self.ready.push_back(Chunk::with_prefix(prefix, message));
        }
        self.queued += len;
        Ok(())
    }

    /// The length of the piece that [`pop`](Outbox::pop) gives next.
    pub(crate) fn next_len(&self) -> Option<usize> {
        match self.ready.front() {
            Some(chunk) => Some(bytes::Buf::remaining(chunk)),
            None if self.batch.is_empty() => None,
            None => Some(self.batch.len()),
        }
    }

    /// The next piece to send: every message queued until the next large
    /// one, or that large message.
    pub(crate) fn pop(&mut self) -> Option<Chunk> {
        if self.ready.is_empty() {
            self.close_batch();
        }
        let chunk = self.ready.pop_front()?;
        self.queued -= bytes::Buf::remaining(&chunk);
        Some(chunk)
    }

    /// Drops everything queued.
    pub(crate) fn clear(&mut self) {
        self.ready.clear();
        self.batch.clear();
        self.queued = 0;
    }

    /// Moves the batch to `ready`. Its buffer's spare room stays for the
    /// next batch, shared with this one until it has gone out.
    fn close_batch(&mut self) {
        if !self.batch.is_empty() {
            self.ready
                .push_back(Chunk::raw(self.batch.split().freeze()));
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Buf;

    use super::*;

    fn drain(chunk: Chunk) -> Vec<u8> {
        let mut chunk = chunk;
        chunk.copy_to_bytes(chunk.remaining()).to_vec()
    }

    #[test]
    fn small_messages_go_out_together() {
        let mut outbox = Outbox::default();
        assert_eq!(outbox.next_len(), None);
        outbox.push(Bytes::from_static(b"ab"), false).unwrap();
        outbox.push(Bytes::new(), false).unwrap();
        outbox.push(Bytes::from_static(b"z"), true).unwrap();
        assert_eq!(outbox.queued(), 18);
        assert_eq!(outbox.next_len(), Some(18));
        let all = drain(outbox.pop().unwrap());
        assert_eq!(
            all,
            [
                0, 0, 0, 0, 2, b'a', b'b', 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, b'z'
            ]
        );
        assert!(outbox.is_empty());
        assert!(outbox.pop().is_none());
    }

    #[test]
    fn large_message_keeps_its_place_and_buffer() {
        let mut outbox = Outbox::default();
        let large = Bytes::from(vec![7; COPY_LIMIT + 1]);
        outbox.push(Bytes::from_static(b"1"), false).unwrap();
        outbox.push(large.clone(), false).unwrap();
        outbox.push(Bytes::from_static(b"2"), false).unwrap();
        assert_eq!(drain(outbox.pop().unwrap()), [0, 0, 0, 0, 1, b'1']);
        let mut chunk = outbox.pop().unwrap();
        assert_eq!(chunk.remaining(), PREFIX_LEN + large.len());
        chunk.advance(PREFIX_LEN);
        // The message itself, not a copy.
        assert_eq!(chunk.chunk().as_ptr(), large.as_ptr());
        assert_eq!(drain(outbox.pop().unwrap()), [0, 0, 0, 0, 1, b'2']);
        assert!(outbox.is_empty());
    }

    #[test]
    fn fills_up_at_the_limit() {
        let mut outbox = Outbox::default();
        let mut pushed = 0;
        while !outbox.is_full() {
            outbox.push(Bytes::new(), false).unwrap();
            pushed += 1;
        }
        assert_eq!(pushed, QUEUE_LIMIT.div_ceil(PREFIX_LEN));
        assert!(outbox.pop().is_some());
        assert!(!outbox.is_full() && outbox.is_empty());
        outbox.push(Bytes::new(), false).unwrap();
        outbox.clear();
        assert!(outbox.is_empty() && outbox.pop().is_none());
    }
}
