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
