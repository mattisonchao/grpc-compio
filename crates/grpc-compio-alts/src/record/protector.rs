//! The record protocol state machine: seals outgoing bytes into frames and
//! opens incoming frames.

use std::fmt;

use bytes::Buf;
use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;

use super::counter::Counter;
use super::crypter::Crypter;
use super::error::RecordError;
use super::frame::HEADER;
use super::frame::LENGTH_FIELD;
use super::frame::MAX_FRAME_SIZE;
use super::frame::MESSAGE_TYPE;
use super::frame::MIN_FRAME_SIZE;
use super::frame::TAG;
use super::frame::TYPE_FIELD;
use super::protocol::RecordProtocol;
use super::protocol::Side;

/// One direction: its cipher and its frame counter.
struct Direction {
    crypter: Crypter,
    counter: Counter,
}

impl Direction {
    fn new(protocol: RecordProtocol, key_data: &[u8], sender: Side) -> Self {
        Direction {
            crypter: Crypter::new(protocol, key_data),
            counter: Counter::new(sender, protocol.counter_bytes()),
        }
    }
}

/// Seals and opens one connection's frames, for one side. No I/O: bytes in,
/// bytes out.
pub(crate) struct Protector {
    protocol: RecordProtocol,
    side: Side,
    max_frame_size: usize,
    seal: Direction,
    open: Direction,
}

impl fmt::Debug for Protector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The keys stay out of debug output.
        f.debug_struct("Protector")
            .field("protocol", &self.protocol)
            .field("side", &self.side)
            .field("max_frame_size", &self.max_frame_size)
            .finish_non_exhaustive()
    }
}

impl Protector {
    /// A protector for `side` under the handshake's `key_data`, of which the
    /// first [`RecordProtocol::key_len`] bytes are used. `max_frame_size`
    /// bounds the frames it seals (the value of their length field), raised
    /// or lowered into 1 KiB..=16 MiB; frames it opens may be up to 16 MiB,
    /// whatever the peer's setting.
    pub(crate) fn new(
        protocol: RecordProtocol,
        key_data: &[u8],
        side: Side,
        max_frame_size: usize,
    ) -> Result<Self, RecordError> {
        let needed = protocol.key_len();
        if key_data.len() < needed {
            return Err(RecordError::KeyTooShort {
                protocol: protocol.name(),
                needed,
                actual: key_data.len(),
            });
        }
        Ok(Protector {
            protocol,
            side,
            max_frame_size: max_frame_size.clamp(MIN_FRAME_SIZE, MAX_FRAME_SIZE),
            seal: Direction::new(protocol, key_data, side),
            open: Direction::new(protocol, key_data, side.peer()),
        })
    }

    /// The largest frame it seals: the most its length field holds.
    #[cfg(test)]
    pub(crate) fn max_frame_size(&self) -> usize {
        self.max_frame_size
    }

    /// The most plaintext one sealed frame carries.
    pub(crate) fn max_plaintext(&self) -> usize {
        self.max_frame_size - TYPE_FIELD - TAG
    }

    /// Seals `plaintext` into as many frames as it needs, appended to `out`.
    /// Empty plaintext is one empty frame.
    ///
    /// On an error, the frames sealed before it stay in `out` (their counter
    /// values are spent) and the failing one is removed.
    pub(crate) fn seal(&mut self, plaintext: &[u8], out: &mut BytesMut) -> Result<(), RecordError> {
        let mut chunks = plaintext.chunks(self.max_plaintext());
        let first = chunks.next().unwrap_or_default();
        self.seal_frame(first, out)?;
        for chunk in chunks {
            self.seal_frame(chunk, out)?;
        }
        Ok(())
    }

    fn seal_frame(&mut self, plaintext: &[u8], out: &mut BytesMut) -> Result<(), RecordError> {
        let counter = self.seal.counter.value()?;
        let start = out.len();
        let length = TYPE_FIELD + plaintext.len() + TAG;
        out.reserve(LENGTH_FIELD + length);
        out.put_u32_le(u32::try_from(length).expect("frames are at most 16 MiB"));
        out.put_u32_le(MESSAGE_TYPE);
        out.put_slice(plaintext);
        let tag = self.seal.crypter.seal(counter, &mut out[start + HEADER..]);
        out.put_slice(tag.as_ref());
        if let Err(err) = self.seal.counter.advance() {
            out.truncate(start);
            return Err(err);
        }
        Ok(())
    }

    /// Opens the frame at the front of `input` and removes it: `None` while
    /// `input` doesn't hold a whole frame yet.
    ///
    /// A header that can't be valid fails as soon as it arrives. A frame
    /// that fails authentication is removed from `input`; the connection is
    /// then unusable.
    pub(crate) fn open(&mut self, input: &mut BytesMut) -> Result<Option<Bytes>, RecordError> {
        let Some(length) = input.first_chunk::<LENGTH_FIELD>() else {
            return Ok(None);
        };
        let length = usize::try_from(u32::from_le_bytes(*length)).unwrap_or(usize::MAX);
        if length > MAX_FRAME_SIZE {
            return Err(RecordError::FrameTooLarge(length));
        }
        if length < TYPE_FIELD + TAG {
            return Err(RecordError::FrameTooShort(length));
        }
        if let Some(header) = input.first_chunk::<HEADER>() {
            let message_type = u32::from_le_bytes(
                header[LENGTH_FIELD..]
                    .try_into()
                    .expect("the header ends with the 4-byte type"),
            );
            if message_type != MESSAGE_TYPE {
                return Err(RecordError::MessageType(message_type));
            }
        }
        if input.len() < LENGTH_FIELD + length {
            return Ok(None);
        }
        let counter = self.open.counter.value()?;
        let mut frame = input.split_to(LENGTH_FIELD + length);
        frame.advance(HEADER);
        let plaintext = self.open.crypter.open(counter, &mut frame)?;
        self.open.counter.advance()?;
        frame.truncate(plaintext);
        Ok(Some(frame.freeze()))
    }

    /// Sets both counters' counting bytes, for tests near their limits.
    #[cfg(test)]
    pub(crate) fn set_counters(&mut self, seal: u64, open: u64) {
        self.seal.counter.set(seal);
        self.open.counter.set(open);
    }
}

#[cfg(test)]
mod tests;
