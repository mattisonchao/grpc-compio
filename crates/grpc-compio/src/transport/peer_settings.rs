//! Following the HTTP/2 SETTINGS on their way in and out, for what h2
//! keeps to itself or can't do.
//!
//! h2 doesn't say what `SETTINGS_MAX_HEADER_LIST_SIZE` the peer announced,
//! so a call can't tell that its metadata is too big for the peer before
//! sending it; and it has no way to cap its own HPACK encoder below the
//! table the peer offers. [`PeerSettings`] follows the frames the peer
//! sends (by their 9-byte headers, skipping payloads), notes the first, and
//! when the encoder is capped, lowers the `SETTINGS_HEADER_TABLE_SIZE` the
//! peer offers before h2 reads it: h2's encoder then uses the smaller table.
//!
//! On the way out, it changes the `SETTINGS_MAX_HEADER_LIST_SIZE` h2
//! announces: h2 refuses header blocks over its own limit in ways gRPC
//! can't report (it answers a request with a bare HTTP 431, and drops the
//! fields of trailers past it), so h2 is given a roomier limit than the one
//! announced, and calls check the announced one themselves.
//!
//! It is sans-IO: bytes in, the bytes to pass on out. Unless it has
//! something to change, it only reads.

/// The 24 bytes a client sends before its first frame.
const CLIENT_PREFACE_LEN: u8 = 24;
const FRAME_HEADER_LEN: usize = 9;
const SETTINGS_ENTRY_LEN: usize = 6;
const SETTINGS: u8 = 0x4;
const ACK: u8 = 0x1;
const HEADER_TABLE_SIZE: u16 = 0x1;
const MAX_HEADER_LIST_SIZE: u16 = 0x6;
/// The largest frame every HTTP/2 endpoint accepts: a SETTINGS frame
/// grows only while it stays within it.
const MIN_MAX_FRAME_SIZE: u32 = 16_384;

/// Which way the bytes go: those to a server start with the client's
/// connection preface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    ToClient,
    ToServer,
}

/// Follows the frames one end sends; see the module docs.
#[derive(Debug)]
pub(crate) struct PeerSettings {
    /// Preface bytes still to pass through.
    preface_left: u8,
    header: [u8; FRAME_HEADER_LEN],
    header_len: usize,
    /// Payload bytes of the current frame still to come.
    payload_left: usize,
    /// Whether the current frame is a SETTINGS frame that isn't an ACK.
    in_settings: bool,
    entry: [u8; SETTINGS_ENTRY_LEN],
    entry_len: usize,
    /// The largest HPACK table h2's encoder may use, if capped.
    encoder_table_cap: Option<u32>,
    /// Whether the cap went into a SETTINGS frame yet.
    cap_sent: bool,
    max_header_list_size: Option<u32>,
    /// A `SETTINGS_MAX_HEADER_LIST_SIZE` to announce in place of another.
    announce: Option<(u32, u32)>,
    /// How many SETTINGS frames (not ACKs) went by whole.
    settings_seen: usize,
}

impl PeerSettings {
    pub(crate) fn new(direction: Direction, encoder_table_cap: Option<u32>) -> Self {
        PeerSettings {
            preface_left: match direction {
                Direction::ToClient => 0,
                Direction::ToServer => CLIENT_PREFACE_LEN,
            },
            header: [0; FRAME_HEADER_LEN],
            header_len: 0,
            payload_left: 0,
            in_settings: false,
            entry: [0; SETTINGS_ENTRY_LEN],
            entry_len: 0,
            encoder_table_cap,
            cap_sent: false,
            max_header_list_size: None,
            announce: None,
            settings_seen: 0,
        }
    }

    /// Has SETTINGS that say `SETTINGS_MAX_HEADER_LIST_SIZE` is `h2s` say
    /// `announced` instead.
    pub(crate) fn announcing(mut self, h2s: u32, announced: u32) -> Self {
        self.announce = (h2s != announced).then_some((h2s, announced));
        self
    }

    /// Whether a SETTINGS frame (not an ACK) went by whole: what it says
    /// is known.
    pub(crate) fn settings_known(&self) -> bool {
        self.settings_seen > 0
    }

    /// Whether the first SETTINGS frame went by whole, and no other frame
    /// is under way.
    pub(crate) fn past_first_settings(&self) -> bool {
        self.settings_seen > 0
            && self.preface_left == 0
            && self.header_len == 0
            && self.payload_left == 0
    }

    /// Whether this changes what h2 reads: then [`read`](Self::read) needs
    /// an `out`.
    pub(crate) fn rewrites(&self) -> bool {
        self.encoder_table_cap.is_some() || self.announce.is_some()
    }

    /// The `SETTINGS_MAX_HEADER_LIST_SIZE` the peer announced last, if any.
    pub(crate) fn max_header_list_size(&self) -> Option<u32> {
        self.max_header_list_size
    }

    /// Reads `input`, the next bytes from the peer. When this
    /// [`rewrites`](Self::rewrites), appends what h2 should read instead to
    /// `out`: the same bytes, the table size capped, and held back while a
    /// frame header or a setting is incomplete.
    pub(crate) fn read(&mut self, mut input: &[u8], mut out: Option<&mut Vec<u8>>) {
        while !input.is_empty() {
            if self.preface_left > 0 {
                let n = input.len().min(usize::from(self.preface_left));
                emit(&mut out, &input[..n]);
                self.preface_left -= n as u8;
                input = &input[n..];
            } else if self.payload_left == 0 {
                let n = input.len().min(FRAME_HEADER_LEN - self.header_len);
                self.header[self.header_len..self.header_len + n].copy_from_slice(&input[..n]);
                self.header_len += n;
                input = &input[n..];
                if self.header_len == FRAME_HEADER_LEN {
                    self.header_len = 0;
                    self.start_frame(&mut out);
                }
            } else if self.in_settings {
                let n = input
                    .len()
                    .min(SETTINGS_ENTRY_LEN - self.entry_len)
                    .min(self.payload_left);
                self.entry[self.entry_len..self.entry_len + n].copy_from_slice(&input[..n]);
                self.entry_len += n;
                self.payload_left -= n;
                input = &input[n..];
                if self.entry_len == SETTINGS_ENTRY_LEN {
                    self.entry_len = 0;
                    self.setting(&mut out);
                } else if self.payload_left == 0 {
                    // A length that isn't a multiple of 6: h2 refuses the
                    // frame; pass it on as it came.
                    emit(&mut out, &self.entry[..self.entry_len]);
                    self.entry_len = 0;
                }
                if self.payload_left == 0 {
                    self.settings_seen += 1;
                }
            } else {
                let n = input.len().min(self.payload_left);
                emit(&mut out, &input[..n]);
                self.payload_left -= n;
                input = &input[n..];
            }
        }
    }

    /// A whole frame header has arrived.
    fn start_frame(&mut self, out: &mut Option<&mut Vec<u8>>) {
        let header = self.header;
        let len = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        self.payload_left = len as usize;
        self.in_settings = header[3] == SETTINGS && header[4] & ACK == 0;
        let inject = match self.encoder_table_cap {
            Some(cap) if self.in_settings && !self.cap_sent => {
                (len + SETTINGS_ENTRY_LEN as u32 <= MIN_MAX_FRAME_SIZE).then_some(cap)
            }
            _ => None,
        };
        if self.in_settings && len == 0 {
            self.settings_seen += 1;
        }
        let Some(cap) = inject else {
            emit(out, &header);
            return;
        };
        // The cap goes first in the peer's first SETTINGS: a peer that
        // never offers a table size leaves h2 at HTTP/2's 4096 bytes
        // otherwise. A size the peer offers after it is capped as well.
        self.cap_sent = true;
        let longer = (len + SETTINGS_ENTRY_LEN as u32).to_be_bytes();
        let mut grown = header;
        grown[..3].copy_from_slice(&longer[1..]);
        emit(out, &grown);
        let mut entry = [0; SETTINGS_ENTRY_LEN];
        entry[..2].copy_from_slice(&HEADER_TABLE_SIZE.to_be_bytes());
        entry[2..].copy_from_slice(&cap.to_be_bytes());
        emit(out, &entry);
    }

    /// A whole setting of a SETTINGS frame has arrived.
    fn setting(&mut self, out: &mut Option<&mut Vec<u8>>) {
        let id = u16::from_be_bytes([self.entry[0], self.entry[1]]);
        let value =
            u32::from_be_bytes([self.entry[2], self.entry[3], self.entry[4], self.entry[5]]);
        match id {
            MAX_HEADER_LIST_SIZE => {
                let value = match self.announce {
                    Some((h2s, announced)) if value == h2s => {
                        self.entry[2..].copy_from_slice(&announced.to_be_bytes());
                        announced
                    }
                    _ => value,
                };
                self.max_header_list_size = Some(value);
            }
            HEADER_TABLE_SIZE => {
                if let Some(cap) = self.encoder_table_cap {
                    self.entry[2..].copy_from_slice(&value.min(cap).to_be_bytes());
                }
            }
            _ => {}
        }
        let entry = self.entry;
        emit(out, &entry);
    }
}

fn emit(out: &mut Option<&mut Vec<u8>>, bytes: &[u8]) {
    if let Some(out) = out {
        out.extend_from_slice(bytes);
    }
}

#[cfg(test)]
mod tests;
