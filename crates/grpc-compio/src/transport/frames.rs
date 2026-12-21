//! Where a byte stream of HTTP/2 frames is, for the wrappers that watch
//! what h2 reads or writes without parsing it: the server's keep-alive
//! enforcement (`PingWatch`) and the client's GOAWAY watch.

/// The length of a frame header.
pub(crate) const HEADER_LEN: usize = 9;

/// Where a byte stream of HTTP/2 frames is: in a frame header, or in a
/// payload with this many bytes left.
#[derive(Debug, Default)]
pub(crate) struct Frames {
    /// Bytes still to skip before the first frame (the preface).
    pub(crate) skip: usize,
    pub(crate) header: [u8; HEADER_LEN],
    pub(crate) header_len: usize,
    pub(crate) payload_left: usize,
}

impl Frames {
    pub(crate) fn after(skip: usize) -> Self {
        Frames {
            skip,
            ..Frames::default()
        }
    }

    /// Whether the next byte starts a frame.
    pub(crate) fn at_boundary(&self) -> bool {
        self.skip == 0 && self.header_len == 0 && self.payload_left == 0
    }

    /// Takes `bytes`, calling `frame` with each frame header completed
    /// (type, flags, payload length).
    pub(crate) fn scan(&mut self, bytes: &[u8], mut frame: impl FnMut(u8, u8, usize)) {
        self.scan_events(bytes, |event| {
            if let Scanned::Header { ty, flags, len } = event {
                frame(ty, flags, len);
            }
        });
    }

    /// Takes `bytes`, calling `event` with each frame header completed and
    /// each piece of a payload.
    pub(crate) fn scan_events(&mut self, mut bytes: &[u8], mut event: impl FnMut(Scanned<'_>)) {
        while !bytes.is_empty() {
            if self.skip > 0 {
                let n = self.skip.min(bytes.len());
                self.skip -= n;
                bytes = &bytes[n..];
            } else if self.payload_left > 0 {
                let n = self.payload_left.min(bytes.len());
                self.payload_left -= n;
                event(Scanned::Payload(&bytes[..n]));
                bytes = &bytes[n..];
            } else {
                let n = (HEADER_LEN - self.header_len).min(bytes.len());
                self.header[self.header_len..self.header_len + n].copy_from_slice(&bytes[..n]);
                self.header_len += n;
                bytes = &bytes[n..];
                if self.header_len == HEADER_LEN {
                    self.header_len = 0;
                    let h = self.header;
                    let len = payload_len(&h);
                    self.payload_left = len;
                    event(Scanned::Header {
                        ty: h[3],
                        flags: h[4],
                        len,
                    });
                }
            }
        }
    }
}

/// What [`Frames::scan_events`] found.
pub(crate) enum Scanned<'a> {
    /// A frame header: its type, flags and payload length.
    Header { ty: u8, flags: u8, len: usize },
    /// The next bytes of the current frame's payload.
    Payload(&'a [u8]),
}

/// The payload length in a frame header.
pub(crate) fn payload_len(header: &[u8]) -> usize {
    usize::from(header[0]) << 16 | usize::from(header[1]) << 8 | usize::from(header[2])
}
