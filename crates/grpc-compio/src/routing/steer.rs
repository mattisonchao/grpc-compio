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
mod tests {
    use super::*;

    const VALID: &[u8] = b"CONNECT core-3:50051 HTTP/1.1\r\nHost: core-3:50051\r\n\r\n";

    /// Feeds `input` in the given chunks, stopping at the first final
    /// decision, and appends the bytes not fed yet to its `bytes` or `rest`,
    /// so results compare equal however the input was split.
    fn feed<'a>(chunks: impl IntoIterator<Item = &'a [u8]>) -> Decision {
        let mut steering = Steering::new();
        let mut unread = Vec::new();
        let mut decision = Decision::NeedMore;
        for chunk in chunks {
            if decision == Decision::NeedMore {
                decision = steering.read(chunk);
            } else {
                unread.extend_from_slice(chunk);
            }
        }
        let join = |bytes: &Bytes| Bytes::from([bytes.as_ref(), &unread].concat());
        match decision {
            Decision::Plain { bytes } => Decision::Plain {
                bytes: join(&bytes),
            },
            Decision::Steer { core, rest } => Decision::Steer {
                core,
                rest: join(&rest),
            },
            other => other,
        }
    }

    /// As [`feed`], through [`Steering::look`] over a buffered reader: what
    /// a look doesn't take stays buffered, in front of the next chunk.
    fn feed_look<'a>(chunks: impl IntoIterator<Item = &'a [u8]>) -> Decision {
        let mut steering = Steering::new();
        let mut buffer = Vec::new();
        let mut decision = Decision::NeedMore;
        for chunk in chunks {
            buffer.extend_from_slice(chunk);
            if decision == Decision::NeedMore {
                let (taken, decided) = steering.look(&buffer);
                assert!(taken <= buffer.len());
                if matches!(decided, Decision::Plain { .. }) {
                    assert_eq!(taken, 0, "a plain connection's bytes stay buffered");
                } else {
                    assert_eq!(taken, buffer.len(), "everything else is taken whole");
                }
                buffer.drain(..taken);
                decision = decided;
            }
        }
        let join = |bytes: &Bytes| Bytes::from([bytes.as_ref(), &buffer].concat());
        match decision {
            Decision::Plain { bytes } => Decision::Plain {
                bytes: join(&bytes),
            },
            Decision::Steer { core, rest } => Decision::Steer {
                core,
                rest: join(&rest),
            },
            other => other,
        }
    }

    fn whole(input: &[u8]) -> Decision {
        let decision = feed([input]);
        assert_eq!(feed_look([input]), decision, "looked at once: {input:?}");
        assert_eq!(
            feed_look(input.chunks(1)),
            decision,
            "looked at byte by byte: {input:?}"
        );
        decision
    }

    #[test]
    fn a_plain_first_look_takes_and_copies_nothing() {
        for first in [
            &b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"[..],
            b"\x16\x03\x01\x02\x00",
        ] {
            let mut steering = Steering::new();
            let (taken, decision) = steering.look(first);
            assert_eq!(taken, 0);
            assert_eq!(
                decision,
                Decision::Plain {
                    bytes: Bytes::new()
                }
            );
        }
        // A prefix of CONNECT that turns out plain gives back what it took.
        let mut steering = Steering::new();
        assert_eq!(steering.look(b"CON"), (3, Decision::NeedMore));
        assert_eq!(steering.look(b"X"), (0, plain(b"CON")));
    }

    fn byte_by_byte(input: &[u8]) -> Decision {
        feed(input.chunks(1))
    }

    /// The decision is the same for one read, one byte at a time, and every
    /// split into two reads.
    fn decide_all_ways(input: &[u8]) -> Decision {
        let once = whole(input);
        assert_eq!(byte_by_byte(input), once, "byte by byte: {input:?}");
        for split in 0..=input.len() {
            let (a, b) = input.split_at(split);
            assert_eq!(feed([a, b]), once, "split at {split}: {input:?}");
        }
        once
    }

    fn steer(core: u32, rest: &[u8]) -> Decision {
        Decision::Steer {
            core,
            rest: Bytes::copy_from_slice(rest),
        }
    }

    fn plain(bytes: &[u8]) -> Decision {
        Decision::Plain {
            bytes: Bytes::copy_from_slice(bytes),
        }
    }

    fn is_refused(decision: &Decision) -> bool {
        matches!(decision, Decision::Refuse { reply, .. } if *reply == REFUSED_REPLY)
    }

    fn request(target: &str, headers: &str) -> Vec<u8> {
        format!("CONNECT {target} HTTP/1.1\r\n{headers}\r\n").into_bytes()
    }

    #[test]
    fn steers_a_valid_request() {
        assert_eq!(decide_all_ways(VALID), steer(3, b""));
        let cases: &[(&[u8], u32)] = &[
            (b"CONNECT core-0:1 HTTP/1.1\r\n\r\n", 0),
            (b"CONNECT core-7:0 HTTP/1.0\r\n\r\n", 7),
            (b"CONNECT core-4294967295:65535 HTTP/1.1\r\n\r\n", u32::MAX),
            (
                b"CONNECT core-12:443 HTTP/1.1\r\nhOsT: elsewhere:1\r\nUser-Agent: x/1\r\nX-Empty:\r\nX-Tab:\ta\tb \r\n\r\n",
                12,
            ),
        ];
        for &(input, core) in cases {
            assert_eq!(decide_all_ways(input), steer(core, b""), "{input:?}");
        }
    }

    #[test]
    fn keeps_a_pipelined_client_hello() {
        let hello = [0x16, 0x03, 0x01, 0x00, 0x05, b'h', b'e', b'l', b'l', b'o'];
        let input = [VALID, &hello].concat();
        assert_eq!(decide_all_ways(&input), steer(3, &hello));
        // Even bytes that look like another head stay in `rest`.
        let input = [VALID, VALID].concat();
        assert_eq!(decide_all_ways(&input), steer(3, VALID));
    }

    #[test]
    fn serves_other_bytes_unchanged() {
        let cases: &[&[u8]] = &[
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
            &[0x16, 0x03, 0x01, 0x02, 0x00, 0x01],
            b"GET / HTTP/1.1\r\n\r\n",
            b"connect core-1:1 HTTP/1.1\r\n\r\n",
            b"CONNECTcore-1:1 HTTP/1.1\r\n\r\n",
            b"CONNECT\tcore-1:1 HTTP/1.1\r\n\r\n",
            b" CONNECT core-1:1 HTTP/1.1\r\n\r\n",
            b"\0",
        ];
        for &input in cases {
            assert_eq!(decide_all_ways(input), plain(input), "{input:?}");
        }
    }

    #[test]
    fn decides_plain_at_the_first_byte_that_cant_continue_connect() {
        let cases: &[(&[u8], usize)] = &[
            (b"PRI * HTTP/2.0", 1),
            (&[0x16, 0x03, 0x01], 1),
            (b"connect ", 1),
            (b"CONNECT", 0),
            (b"CONNECTX", 8),
            (b"CONNEX", 6),
            (b"C\r\n", 2),
        ];
        for &(input, at) in cases {
            let mut steering = Steering::new();
            for (i, &byte) in input.iter().enumerate() {
                let decision = steering.read(&[byte]);
                if i + 1 == at {
                    assert_eq!(decision, plain(&input[..at]), "{input:?}");
                    break;
                }
                assert_eq!(decision, Decision::NeedMore, "{input:?} byte {i}");
            }
        }
    }

    #[test]
    fn waits_for_an_incomplete_head() {
        let cases: &[&[u8]] = &[
            b"",
            b"C",
            b"CONNECT ",
            b"CONNECT core-1:1 HTTP/1.1",
            b"CONNECT core-1:1 HTTP/1.1\r\n",
            b"CONNECT core-1:1 HTTP/1.1\r\nHost: x\r\n\r",
            b"CONNECT core-1:1 HTTP/1.1\r",
        ];
        for &input in cases {
            assert_eq!(decide_all_ways(input), Decision::NeedMore, "{input:?}");
        }
    }

    #[test]
    fn refuses_other_targets_and_bad_request_lines() {
        let cases: &[&[u8]] = &[
            b"CONNECT example.com:443 HTTP/1.1\r\n\r\n",
            b"CONNECT 127.0.0.1:50051 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1.example.com:443 HTTP/1.1\r\n\r\n",
            b"CONNECT Core-1:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core1:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1: HTTP/1.1\r\n\r\n",
            b"CONNECT core-1:443:1 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1:65536 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1:-1 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1:+1 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1:0443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-01:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-00:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-+1:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core--1:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core- 1:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1x:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-4294967296:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-99999999999999999999999:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1:443 HTTP/2.0\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.2\r\n\r\n",
            b"CONNECT core-1:443 http/1.1\r\n\r\n",
            b"CONNECT core-1:443\r\n\r\n",
            b"CONNECT core-1:443  HTTP/1.1\r\n\r\n",
            b"CONNECT  core-1:443 HTTP/1.1\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1 \r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1 x\r\n\r\n",
            b"CONNECT \r\n\r\n",
        ];
        for &input in cases {
            let decision = decide_all_ways(input);
            assert!(is_refused(&decision), "{input:?}: {decision:?}");
        }
    }

    #[test]
    fn refuses_smuggling() {
        let cases: &[&[u8]] = &[
            b"CONNECT core-1:443 HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello",
            b"CONNECT core-1:443 HTTP/1.1\r\ncontent-length: 0\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nTRANSFER-ENCODING: identity\r\n\r\n",
            // Whitespace before the colon hides the name from some parsers.
            b"CONNECT core-1:443 HTTP/1.1\r\nContent-Length : 5\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nHost: a\r\n folded\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nHost: a\r\n\tfolded\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\n Host: a\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\nHost: a\n\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nHost: a\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\n\n",
            b"CONNECT core-1:443 HTTP/1.1\rHost: a\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nHost: a\rb\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nHost: a\0\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nno-colon\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\n: empty-name\r\n\r\n",
            b"CONNECT core-1:443 HTTP/1.1\r\nBad Name: x\r\n\r\n",
        ];
        for &input in cases {
            let decision = decide_all_ways(input);
            assert!(is_refused(&decision), "{input:?}: {decision:?}");
        }
    }

    #[test]
    fn refuses_a_bare_line_feed_without_waiting_for_the_head_to_end() {
        let input = b"CONNECT core-1:443 HTTP/1.1\nHost";
        assert!(is_refused(&decide_all_ways(input)));
    }

    #[test]
    fn limits_the_head_to_1024_bytes() {
        /// A valid head of exactly `len` bytes, padded with a header.
        fn head_of(len: usize) -> Vec<u8> {
            let base = request("core-5:443", "X-Pad: \r\n").len();
            let head = request(
                "core-5:443",
                &format!("X-Pad: {}\r\n", "a".repeat(len - base)),
            );
            assert_eq!(head.len(), len, "the padding is off");
            head
        }
        let at_limit = head_of(MAX_HEAD);
        assert_eq!(decide_all_ways(&at_limit), steer(5, b""));
        let with_rest = [&at_limit[..], b"tls"].concat();
        assert_eq!(decide_all_ways(&with_rest), steer(5, b"tls"));

        let over = head_of(MAX_HEAD + 1);
        assert!(is_refused(&decide_all_ways(&over)));
        // Refused as soon as byte 1024 arrives without the head ending.
        let mut steering = Steering::new();
        assert_eq!(steering.read(&over[..MAX_HEAD - 1]), Decision::NeedMore);
        assert!(is_refused(&steering.read(&over[MAX_HEAD - 1..MAX_HEAD])));

        let endless = [b"CONNECT core-5:443 HTTP/1.1\r\n".as_slice(), &[b'a'; 2000]].concat();
        assert!(is_refused(&whole(&endless)));
        assert!(is_refused(&byte_by_byte(&endless)));
    }

    #[test]
    fn core_number_edges() {
        let cases: &[(&str, Option<u32>)] = &[
            ("core-0:1", Some(0)),
            ("core-1:1", Some(1)),
            ("core-10:1", Some(10)),
            ("core-4294967295:1", Some(u32::MAX)),
            ("core-4294967296:1", None),
            ("core-:1", None),
            ("core-01:1", None),
            ("core-007:1", None),
            ("core-+1:1", None),
            ("core-1e3:1", None),
        ];
        for &(target, core) in cases {
            let decision = decide_all_ways(&request(target, ""));
            match core {
                Some(core) => assert_eq!(decision, steer(core, b""), "{target}"),
                None => assert!(is_refused(&decision), "{target}: {decision:?}"),
            }
        }
    }

    #[test]
    fn replies() {
        assert_eq!(
            &accepted_reply(0)[..],
            b"HTTP/1.1 200 OK\r\nX-Core-Id: 0\r\n\r\n"
        );
        assert_eq!(
            &accepted_reply(u32::MAX)[..],
            b"HTTP/1.1 200 OK\r\nX-Core-Id: 4294967295\r\n\r\n"
        );
        assert_eq!(
            REFUSED_REPLY,
            b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        assert_eq!(READ_DEADLINE, Duration::from_secs(5));
    }

    /// Mutations of valid requests never panic, and decide the same way
    /// however the input is split.
    #[test]
    fn fuzz_mutations() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let seeds: &[&[u8]] = &[
            VALID,
            b"CONNECT core-0:1 HTTP/1.0\r\n\r\n\x16\x03\x01",
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
        ];
        let alphabet = b"CONNECT core-0123456789:HTTP/1.\r\n \tLengthTransfer-Encoding\0\x16";
        for round in 0..3000 {
            let mut input = seeds[round % seeds.len()].to_vec();
            for _ in 0..1 + next() % 4 {
                let at = (next() as usize) % (input.len() + 1);
                let byte = alphabet[(next() as usize) % alphabet.len()];
                match next() % 3 {
                    0 if at < input.len() => input[at] = byte,
                    1 if at < input.len() => {
                        input.remove(at);
                    }
                    _ => input.insert(at, byte),
                }
            }
            let decision = decide_all_ways(&input);
            match &decision {
                Decision::Plain { bytes } => {
                    assert_eq!(&bytes[..], &input[..]);
                    assert!(!input.starts_with(CONNECT));
                }
                Decision::Steer { rest, .. } => {
                    assert!(input.starts_with(CONNECT));
                    assert!(input.ends_with(rest));
                    assert!(input.len() - rest.len() <= MAX_HEAD);
                }
                Decision::Refuse { .. } | Decision::NeedMore => {
                    assert!(input.starts_with(&CONNECT[..input.len().min(CONNECT.len())]));
                }
            }
        }
    }
}
