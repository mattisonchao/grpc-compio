//! DATA the client sends on a stream after its own RST_STREAM, kept from h2.
//!
//! h2 0.4.21 closes the whole connection with GOAWAY PROTOCOL_ERROR on such
//! DATA when it still holds the stream: it had scheduled its own reset of
//! the stream (the handler let go of it before the client's END_STREAM), and
//! the client's RST_STREAM came in before that reset went out. RFC 9113
//! §5.1 makes that DATA a stream error (STREAM_CLOSED), and h2 answers it so
//! in every other order. gRPC Java clients send an empty END_STREAM DATA
//! right behind their RST_STREAM, so the race drops every call on their
//! connections (#261).
//!
//! [`LateData`] finds such DATA in the bytes read, before h2 gets them, and
//! turns each into a frame of a type h2 doesn't know (which HTTP/2 requires
//! it to ignore), keeping its length. The server then answers it as h2 does
//! in the other orders: RST_STREAM(STREAM_CLOSED) for the stream, once, and
//! a WINDOW_UPDATE giving its bytes back to the connection window. All of
//! this can go once h2 treats DATA after a remote reset as a stream error.

use super::HEADER_LEN;

const DATA: u8 = 0x0;
const RST_STREAM: u8 = 0x3;
const WINDOW_UPDATE: u8 = 0x8;
const END_STREAM: u8 = 0x1;
const STREAM_CLOSED: u32 = 0x5;

/// The type a hidden DATA frame takes: not one h2 knows, so it skips it.
pub(super) const HIDDEN: u8 = 0xfa;

/// How many reset streams are remembered at least, whatever the server's
/// limit on resets before accept says: a client may reset this many calls
/// in a burst and send their late DATA after all the resets. Each takes 8
/// bytes, and only until its END_STREAM comes.
pub(crate) const MIN_REMEMBERED: usize = 1024;

/// The largest WINDOW_UPDATE increment.
const MAX_INCREMENT: u64 = 0x7fff_ffff;

/// A stream the client reset.
#[derive(Clone, Copy, Debug)]
struct Reset {
    stream: u32,
    /// Whether DATA came on it after the reset, which a STREAM_CLOSED
    /// answers (once).
    late: Late,
    /// Whether that DATA ended the stream: nothing more comes on it.
    ended: bool,
}

/// Where a reset stream's STREAM_CLOSED is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Late {
    /// No DATA came on it yet.
    None,
    /// DATA came on it: STREAM_CLOSED is to be sent.
    Unanswered,
    /// STREAM_CLOSED was sent.
    Answered,
}

/// Finds DATA after the client's RST_STREAM in the bytes read, and what to
/// send for it. Sans-IO: [`LateData::filter`] takes the bytes read,
/// [`LateData::answer`] gives the frames to write.
#[derive(Debug)]
pub(super) struct LateData {
    /// Bytes still to skip before the first frame (the preface).
    skip: usize,
    /// Payload bytes left in the current frame.
    payload_left: usize,
    /// The streams the client reset, by stream id. Ids only grow, so the
    /// first is the oldest.
    resets: Vec<Reset>,
    /// How many of them are remembered at most. Past it, the oldest is
    /// forgotten: DATA on it then reaches h2 as before.
    remembered: usize,
    /// Whether a STREAM_CLOSED is to be sent.
    unanswered: bool,
    /// Bytes of hidden DATA not yet given back.
    owed: u64,
}

impl LateData {
    /// After `skip` bytes of preface, remembering up to `remembered` reset
    /// streams.
    pub(super) fn new(skip: usize, remembered: usize) -> Self {
        LateData {
            skip,
            payload_left: 0,
            resets: Vec::new(),
            remembered: remembered.max(1),
            unanswered: false,
            owed: 0,
        }
    }

    /// Takes `bytes` read, which start at a frame header or inside a
    /// payload, as the last call left off, and hides the late DATA in them.
    /// Returns how many of them can go on to h2: the rest is the start of a
    /// frame header not yet complete, to be given again, in front of the
    /// next bytes.
    pub(super) fn filter(&mut self, bytes: &mut [u8]) -> usize {
        let mut at = 0;
        loop {
            let left = if self.skip > 0 {
                &mut self.skip
            } else {
                &mut self.payload_left
            };
            let n = (*left).min(bytes.len() - at);
            *left -= n;
            at += n;
            if bytes.len() - at < HEADER_LEN {
                // At the end, or in a header that isn't complete yet.
                return at;
            }
            self.payload_left = self.header(&mut bytes[at..at + HEADER_LEN]);
            at += HEADER_LEN;
        }
    }

    /// Takes one frame header, hiding it if it is late DATA; returns its
    /// payload length.
    fn header(&mut self, header: &mut [u8]) -> usize {
        let len =
            usize::from(header[0]) << 16 | usize::from(header[1]) << 8 | usize::from(header[2]);
        let stream = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
        match header[3] {
            RST_STREAM if stream != 0 => self.remember(stream),
            DATA if !self.resets.is_empty() => {
                if let Ok(i) = self.resets.binary_search_by_key(&stream, |r| r.stream) {
                    let reset = &mut self.resets[i];
                    header[3] = HIDDEN;
                    self.owed += len as u64;
                    if reset.late == Late::None {
                        reset.late = Late::Unanswered;
                        self.unanswered = true;
                    }
                    reset.ended |= header[4] & END_STREAM != 0;
                    if reset.ended && reset.late == Late::Answered {
                        // Answered before, and nothing more comes on it.
                        self.resets.remove(i);
                    }
                }
            }
            _ => {}
        }
        len
    }

    /// Remembers a stream the client reset, forgetting the oldest one if
    /// it must.
    fn remember(&mut self, stream: u32) {
        let Err(i) = self.resets.binary_search_by_key(&stream, |r| r.stream) else {
            return; // already remembered
        };
        let reset = Reset {
            stream,
            late: Late::None,
            ended: false,
        };
        if self.resets.len() < self.remembered {
            self.resets.insert(i, reset);
        } else if i > 0 {
            // Full: the oldest makes room, unless this one is older still.
            self.resets.remove(0);
            self.resets.insert(i - 1, reset);
        }
    }

    /// Whether there is something to send: a STREAM_CLOSED or bytes to give
    /// back.
    pub(super) fn has_answer(&self) -> bool {
        self.owed > 0 || self.unanswered
    }

    /// Appends the frames to send to `out`, as sent from then on: a
    /// RST_STREAM(STREAM_CLOSED) for each stream with hidden DATA not yet
    /// answered, then a WINDOW_UPDATE for the connection with the hidden
    /// bytes. A stream whose hidden DATA ended it is forgotten.
    pub(super) fn answer(&mut self, out: &mut Vec<u8>) {
        if self.unanswered {
            self.unanswered = false;
            for reset in &mut self.resets {
                if reset.late == Late::Unanswered {
                    reset.late = Late::Answered;
                    push_frame(out, RST_STREAM, reset.stream, STREAM_CLOSED);
                }
            }
            self.resets.retain(|r| !r.ended);
        }
        while self.owed > 0 {
            let n = self.owed.min(MAX_INCREMENT);
            self.owed -= n;
            push_frame(out, WINDOW_UPDATE, 0, n as u32);
        }
    }
}

/// A frame with a 4-byte payload: RST_STREAM or WINDOW_UPDATE.
fn push_frame(out: &mut Vec<u8>, ty: u8, stream: u32, value: u32) {
    out.extend_from_slice(&[0, 0, 4, ty, 0]);
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(&value.to_be_bytes());
}

#[cfg(test)]
mod tests;
