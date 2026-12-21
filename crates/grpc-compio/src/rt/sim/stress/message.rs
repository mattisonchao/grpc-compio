//! The messages of a stress stream, and what a receiver makes of them.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_core::Stream;

use crate::Status;

/// The header of every stress message: stream and sequence number.
const HEADER: usize = 16;

/// Message `seq` of stream `stream`, padded to `size` bytes.
pub(super) fn message(stream: u64, seq: u64, size: usize) -> Bytes {
    let mut out = BytesMut::with_capacity(size.max(HEADER));
    out.put_u64(stream);
    out.put_u64(seq);
    out.resize(size.max(HEADER), 0xa5);
    out.freeze()
}

/// The stream and sequence number of a message.
pub(super) fn parse(mut message: Bytes) -> Result<(u64, u64), Status> {
    if message.len() < HEADER {
        return Err(Status::internal("a stress message is too short"));
    }
    Ok((message.get_u64(), message.get_u64()))
}

/// Four numbers in one message: a request for server streams, or a
/// client stream's summary.
pub(super) fn quad(values: [u64; 4]) -> Bytes {
    let mut out = BytesMut::with_capacity(32);
    for value in values {
        out.put_u64(value);
    }
    out.freeze()
}

pub(super) fn parse_quad(mut message: Bytes) -> Result<[u64; 4], Status> {
    if message.len() < 32 {
        return Err(Status::internal("a stress control message is too short"));
    }
    Ok([0; 4].map(|_| message.get_u64()))
}

/// Messages `0..count` of stream `stream`, as fast as they are taken.
pub(super) struct Numbered {
    stream: u64,
    next: u64,
    count: u64,
    size: usize,
}

impl Numbered {
    pub(super) fn new(stream: u64, count: u64, size: usize) -> Self {
        Self {
            stream,
            next: 0,
            count,
            size,
        }
    }
}

impl Stream for Numbered {
    type Item = Bytes;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Bytes>> {
        if self.next == self.count {
            return Poll::Ready(None);
        }
        let message = message(self.stream, self.next, self.size);
        self.next += 1;
        Poll::Ready(Some(message))
    }
}

/// What a receiver saw of one stream.
#[derive(Debug, Default)]
pub(super) struct Seen {
    seqs: BTreeSet<u64>,
    last: Option<u64>,
    pub(super) received: u64,
    pub(super) duplicated: u64,
    pub(super) reordered: u64,
}

impl Seen {
    pub(super) fn see(&mut self, seq: u64) {
        self.received += 1;
        if !self.seqs.insert(seq) {
            self.duplicated += 1;
        } else if self.last.is_some_and(|last| seq < last) {
            self.reordered += 1;
        }
        self.last = Some(self.last.map_or(seq, |last| last.max(seq)));
    }

    /// The messages missing before the last one seen.
    pub(super) fn gaps(&self) -> u64 {
        self.last
            .map_or(0, |last| last + 1 - self.seqs.len() as u64)
    }
}
