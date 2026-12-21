//! CONNECT steering, server side: the first bytes of an accepted connection
//! decide which core serves it, before TLS and HTTP/2 start.
//!
//! A client that wants core `K` opens the connection with
//!
//! ```text
//! CONNECT core-<K>:<port> HTTP/1.1\r\n<headers>\r\n
//! ```
//!
//! and the server answers [`accepted_reply`], then hands the socket to core
//! `K`. Anything that doesn't start with `CONNECT ` (an HTTP/2 preface, a TLS
//! record) is served here, unchanged. A CONNECT to any other target is
//! refused with [`REFUSED_REPLY`]: the server is never an open proxy.
//!
//! [`Steering`] is the sans-IO parser: the driver shows it what the
//! connection has buffered ([`Steering::look`]) and acts on its
//! [`Decision`]. Checking `K` against the core count, and the
//! [`READ_DEADLINE`], are the driver's job.

use std::time::Duration;

use bytes::Bytes;
use bytes::BytesMut;

/// How long a connection may take to send a complete CONNECT head, once its
/// first bytes look like one.
pub(crate) const READ_DEADLINE: Duration = Duration::from_secs(5);

/// The longest CONNECT head accepted, including the `\r\n\r\n` that ends it.
pub(crate) const MAX_HEAD: usize = 1024;

/// The reply to a refused CONNECT. The server closes the connection after
/// sending it.
pub(crate) const REFUSED_REPLY: &[u8] =
    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

/// The method, with its separator, that starts a steering request.
const CONNECT: &[u8] = b"CONNECT ";

/// The target's prefix: `core-<K>:<port>`.
const TARGET_PREFIX: &[u8] = b"core-";

/// The reply to an accepted CONNECT: `serving_core` is the core that serves
/// the connection, which is the accepting core when the requested one is out
/// of range.
pub(crate) fn accepted_reply(serving_core: u32) -> Bytes {
    Bytes::from(format!(
        "HTTP/1.1 200 OK\r\nX-Core-Id: {serving_core}\r\n\r\n"
    ))
}

/// What to do with a newly accepted connection, given what it sent so far.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Decision {
    /// It may still be a CONNECT request: read more.
    NeedMore,
    /// Not a CONNECT request: serve the connection here. `bytes` is
    /// everything read so far, to be served as if it were never read.
    Plain { bytes: Bytes },
    /// A valid steering request for core `core`, which may be out of range.
    /// Send [`accepted_reply`], then serve the connection on the chosen core.
    /// `rest` came after the head (say, a pipelined TLS ClientHello) and goes
    /// with the socket.
    Steer { core: u32, rest: Bytes },
    /// A CONNECT that isn't a valid steering request: send `reply`, then
    /// close. `why` is for logs.
    Refuse {
        reply: &'static [u8],
        why: &'static str,
    },
}

/// The steering parser for one connection. Feed it with [`Steering::look`]
/// until it returns something other than [`Decision::NeedMore`]; it is done
/// after that.
#[derive(Debug, Default)]
pub(crate) struct Steering {
    head: BytesMut,
}

impl Steering {
    pub(crate) fn new() -> Self {
        Steering::default()
    }

    /// Takes the bytes just read from the connection. The decision depends
    /// only on all the bytes read so far, never on how they were split into
    /// reads. The model [`look`](Self::look) is tested against.
    #[cfg(test)]
    pub(crate) fn read(&mut self, bytes: &[u8]) -> Decision {
        self.head.extend_from_slice(bytes);
        let decision = decide(&self.head);
        match decision {
            Decided::NeedMore => Decision::NeedMore,
            Decided::Plain => Decision::Plain {
                bytes: std::mem::take(&mut self.head).freeze(),
            },
            Decided::Steer { core, head_len } => {
                let rest = self.head.split_off(head_len).freeze();
                self.head.clear();
                Decision::Steer { core, rest }
            }
            Decided::Refuse(why) => {
                self.head.clear();
                Decision::Refuse {
                    reply: REFUSED_REPLY,
                    why,
                }
            }
        }
    }

    /// Looks at the bytes the connection has buffered, and says how many of
    /// them it takes, with its decision. The decisions are those of
    /// [`read`](Self::read) given the same bytes, but nothing is copied on
    /// the common path, a connection that isn't steered:
    ///
    /// - [`NeedMore`](Decision::NeedMore): it took all of `buffered`.
    /// - [`Plain`](Decision::Plain): it took none of `buffered`, which stays
    ///   in the connection's buffer; `bytes` holds what earlier looks took,
    ///   to be served before it (empty when the first look decided).
    /// - [`Steer`](Decision::Steer) and [`Refuse`](Decision::Refuse): it
    ///   took all of `buffered`; what came after the head is in `rest`.
    pub(crate) fn look(&mut self, buffered: &[u8]) -> (usize, Decision) {
        let held = self.head.len();
        let decided = if held == 0 {
            decide(buffered)
        } else {
            self.head.extend_from_slice(buffered);
            decide(&self.head)
        };
        let all = buffered.len();
        match decided {
            Decided::NeedMore => {
                if held == 0 {
                    self.head.extend_from_slice(buffered);
                }
                (all, Decision::NeedMore)
            }
            Decided::Plain => {
                self.head.truncate(held);
                let bytes = std::mem::take(&mut self.head).freeze();
                (0, Decision::Plain { bytes })
            }
            Decided::Steer { core, head_len } => {
                // The head ends in `buffered`: an earlier look would have
                // decided otherwise.
                let rest = match held {
                    0 => Bytes::copy_from_slice(&buffered[head_len..]),
                    _ => self.head.split_off(head_len).freeze(),
                };
                self.head.clear();
                (all, Decision::Steer { core, rest })
            }
            Decided::Refuse(why) => {
                self.head.clear();
                let reply = REFUSED_REPLY;
                (all, Decision::Refuse { reply, why })
            }
        }
    }
}

/// [`Decision`] without the bytes, as computed from the buffer.
enum Decided {
    NeedMore,
    Plain,
    Steer { core: u32, head_len: usize },
    Refuse(&'static str),
}

/// Decides from everything read so far. Every final answer for a buffer is
/// also the answer for any longer buffer that starts with it, which is what
/// makes the parser independent of how reads are split.
fn decide(buffer: &[u8]) -> Decided {
    let prefix = buffer.len().min(CONNECT.len());
    if buffer[..prefix] != CONNECT[..prefix] {
        return Decided::Plain;
    }
    if buffer.len() < CONNECT.len() {
        return Decided::NeedMore;
    }
    // The head must end within MAX_HEAD bytes.
    let window = &buffer[..buffer.len().min(MAX_HEAD)];
    let end = window
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|i| i + 4);
    let head = &window[..end.unwrap_or(window.len())];
    // Bare CR or LF, anywhere in the head so far: refuse now rather than at
    // the deadline.
    for (i, &byte) in head.iter().enumerate() {
        let bare = match byte {
            b'\n' => i == 0 || head[i - 1] != b'\r',
            b'\r' => head.get(i + 1).is_some_and(|&next| next != b'\n'),
            _ => false,
        };
        if bare {
            return Decided::Refuse("a bare CR or LF in the request head");
        }
    }
    match end {
        Some(end) => match parse_head(&buffer[..end]) {
            Ok(core) => Decided::Steer {
                core,
                head_len: end,
            },
            Err(why) => Decided::Refuse(why),
        },
        None if buffer.len() >= MAX_HEAD => Decided::Refuse("the request head is too long"),
        None => Decided::NeedMore,
    }
}

/// Parses a complete head, which ends with `\r\n\r\n`, has no bare CR or LF
/// and starts with `CONNECT `. Returns the requested core.
fn parse_head(head: &[u8]) -> Result<u32, &'static str> {
    let head = &head[..head.len() - 4];
    let mut lines = head.split(|&b| b == b'\n').map(|line| {
        // Every LF here follows a CR, and the last line had its CRLF cut.
        line.strip_suffix(b"\r").unwrap_or(line)
    });
    let request_line = lines.next().unwrap_or_default();
    let core = parse_request_line(request_line)?;
    for line in lines {
        check_header(line)?;
    }
    Ok(core)
}

/// `CONNECT core-<K>:<port> HTTP/1.1`, with single spaces.
fn parse_request_line(line: &[u8]) -> Result<u32, &'static str> {
    let mut parts = line.splitn(3, |&b| b == b' ');
    let (Some(b"CONNECT"), Some(target), Some(version)) =
        (parts.next(), parts.next(), parts.next())
    else {
        return Err("a malformed request line");
    };
    if version != b"HTTP/1.1" && version != b"HTTP/1.0" {
        return Err("an unsupported HTTP version");
    }
    let Some(target) = target.strip_prefix(TARGET_PREFIX) else {
        return Err("a CONNECT target other than core-<K>:<port>");
    };
    let Some(colon) = target.iter().position(|&b| b == b':') else {
        return Err("a CONNECT target without a port");
    };
    let core = parse_decimal(&target[..colon])
        .and_then(|core| u32::try_from(core).ok())
        .ok_or("a core number that isn't a decimal u32")?;
    parse_decimal(&target[colon + 1..])
        .and_then(|port| u16::try_from(port).ok())
        .ok_or("a port that isn't a decimal u16")?;
    Ok(core)
}

/// A decimal number in its one spelling: ASCII digits only, no sign, no
/// leading zero (except `0` itself). `None` if it isn't one or exceeds u64.
fn parse_decimal(digits: &[u8]) -> Option<u64> {
    if digits.is_empty() || (digits.len() > 1 && digits[0] == b'0') {
        return None;
    }
    digits.iter().try_fold(0u64, |value, &digit| {
        if !digit.is_ascii_digit() {
            return None;
        }
        value.checked_mul(10)?.checked_add(u64::from(digit - b'0'))
    })
}

/// One header line: `name: value`. Refuses continuation lines, malformed
/// names, control bytes in values, and the headers that frame a body.
fn check_header(line: &[u8]) -> Result<(), &'static str> {
    if line.first().is_some_and(|&b| b == b' ' || b == b'\t') {
        return Err("a folded header line");
    }
    let Some(colon) = line.iter().position(|&b| b == b':') else {
        return Err("a header line without a colon");
    };
    let (name, value) = (&line[..colon], &line[colon + 1..]);
    if name.is_empty() || !name.iter().all(|&b| is_token(b)) {
        return Err("a malformed header name");
    }
    if value.iter().any(|&b| (b < 0x20 && b != b'\t') || b == 0x7f) {
        return Err("a control byte in a header value");
    }
    if name.eq_ignore_ascii_case(b"content-length")
        || name.eq_ignore_ascii_case(b"transfer-encoding")
    {
        return Err("a CONNECT request with a body");
    }
    Ok(())
}

/// An HTTP token character (RFC 9110, `tchar`).
fn is_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

#[cfg(test)]
mod tests;
