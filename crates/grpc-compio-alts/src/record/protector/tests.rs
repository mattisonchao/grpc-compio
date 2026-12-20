use super::*;

const PLAIN_KEY: [u8; 16] = [7; 16];

fn key_data() -> Vec<u8> {
    (0u8..44).map(|i| i.wrapping_mul(37) ^ 0x5a).collect()
}

const PROTOCOLS: [RecordProtocol; 2] = [RecordProtocol::Aes128Gcm, RecordProtocol::Aes128GcmRekey];

/// A client and a server protector sharing a key.
fn pair(protocol: RecordProtocol, max_frame_size: usize) -> (Protector, Protector) {
    let key = key_data();
    (
        Protector::new(protocol, &key, Side::Client, max_frame_size).unwrap(),
        Protector::new(protocol, &key, Side::Server, max_frame_size).unwrap(),
    )
}

/// Opens every frame in `wire`, which must hold whole frames only.
fn open_all(protector: &mut Protector, mut wire: BytesMut) -> Vec<Bytes> {
    let mut out = Vec::new();
    while let Some(plaintext) = protector.open(&mut wire).unwrap() {
        out.push(plaintext);
    }
    assert!(
        wire.is_empty(),
        "{} bytes of a partial frame left",
        wire.len()
    );
    out
}

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

#[test]
fn round_trips_both_ways_for_both_protocols() {
    for protocol in PROTOCOLS {
        let (mut client, mut server) = pair(protocol, 16 * 1024);
        for round in 0..3 {
            let message = format!("{} round {round}", protocol.name());
            let mut wire = BytesMut::new();
            client.seal(message.as_bytes(), &mut wire).unwrap();
            assert_eq!(open_all(&mut server, wire), [message.as_bytes()]);

            let mut wire = BytesMut::new();
            server.seal(b"reply", &mut wire).unwrap();
            assert_eq!(open_all(&mut client, wire), [&b"reply"[..]]);
        }
    }
}

#[test]
fn frame_layout() {
    let (mut client, _) = pair(RecordProtocol::Aes128Gcm, 16 * 1024);
    let mut wire = BytesMut::from(&b"prefix"[..]);
    client.seal(b"abc", &mut wire).unwrap();
    // Appended after what `out` held.
    assert_eq!(&wire[..6], b"prefix");
    let frame = &wire[6..];
    assert_eq!(frame.len(), 4 + 4 + 3 + 16);
    assert_eq!(frame[..4], 23u32.to_le_bytes());
    assert_eq!(frame[4..8], 6u32.to_le_bytes());
    assert_ne!(&frame[8..11], b"abc", "the payload is encrypted");
}

#[test]
fn the_two_directions_never_share_a_nonce() {
    // Same key, same plaintext, same counter value: the side bit makes the
    // frames differ, and a frame doesn't open as if the peer had sent it.
    for protocol in PROTOCOLS {
        let (mut client, mut server) = pair(protocol, 16 * 1024);
        let mut from_client = BytesMut::new();
        client.seal(b"same", &mut from_client).unwrap();
        let mut from_server = BytesMut::new();
        server.seal(b"same", &mut from_server).unwrap();
        assert_ne!(from_client, from_server);

        let key = key_data();
        let mut other_client = Protector::new(protocol, &key, Side::Client, 16 * 1024).unwrap();
        assert_eq!(
            other_client.open(&mut from_client),
            Err(RecordError::Authentication)
        );
    }
}

#[test]
fn key_data_must_be_long_enough() {
    let err =
        Protector::new(RecordProtocol::Aes128GcmRekey, &[0; 43], Side::Client, 0).unwrap_err();
    assert_eq!(
        err,
        RecordError::KeyTooShort {
            protocol: "ALTSRP_GCM_AES128_REKEY",
            needed: 44,
            actual: 43
        }
    );
    assert_eq!(
        err.to_string(),
        "ALTSRP_GCM_AES128_REKEY needs 44 bytes of key data, got 43"
    );
    assert!(Protector::new(RecordProtocol::Aes128Gcm, &[0; 15], Side::Client, 0).is_err());
    // Longer key data is fine: the prefix is used.
    let mut long = PLAIN_KEY.to_vec();
    long.extend_from_slice(&[0xee; 28]);
    let mut a = Protector::new(RecordProtocol::Aes128Gcm, &long, Side::Client, 0).unwrap();
    let mut b = Protector::new(RecordProtocol::Aes128Gcm, &PLAIN_KEY, Side::Server, 0).unwrap();
    let mut wire = BytesMut::new();
    a.seal(b"prefix only", &mut wire).unwrap();
    assert_eq!(open_all(&mut b, wire), [&b"prefix only"[..]]);
}

#[test]
fn max_frame_size_is_clamped() {
    let key = key_data();
    let make = |size| Protector::new(RecordProtocol::Aes128Gcm, &key, Side::Client, size).unwrap();
    assert_eq!(make(0).max_frame_size(), 1024);
    assert_eq!(make(1023).max_frame_size(), 1024);
    assert_eq!(make(64 * 1024).max_frame_size(), 64 * 1024);
    assert_eq!(make(usize::MAX).max_frame_size(), 16 * 1024 * 1024);
    assert_eq!(make(1024).max_plaintext(), 1024 - 20);
}

#[test]
fn splits_into_full_frames() {
    let (mut client, mut server) = pair(RecordProtocol::Aes128GcmRekey, 1024);
    let message = pattern(1004 * 3 + 10);
    let mut wire = BytesMut::new();
    client.seal(&message, &mut wire).unwrap();
    // Three full frames (length field 1024) and one of 10 bytes.
    assert_eq!(wire.len(), 3 * (4 + 1024) + (4 + 4 + 10 + 16));
    for frame in 0..3 {
        let at = frame * 1028;
        assert_eq!(wire[at..at + 4], 1024u32.to_le_bytes());
    }
    let opened = open_all(&mut server, wire);
    assert_eq!(
        opened.iter().map(Bytes::len).collect::<Vec<_>>(),
        [1004, 1004, 1004, 10]
    );
    assert_eq!(opened.concat(), message);
}

#[test]
fn empty_and_largest_frames() {
    for protocol in PROTOCOLS {
        let (mut client, mut server) = pair(protocol, usize::MAX);
        // Empty plaintext: one frame holding only the tag.
        let mut wire = BytesMut::new();
        client.seal(&[], &mut wire).unwrap();
        assert_eq!(wire.len(), 4 + 4 + 16);
        assert_eq!(open_all(&mut server, wire), [Bytes::new()]);

        // The largest frame: a length field of 16 MiB.
        let message = pattern(16 * 1024 * 1024 - 20);
        let mut wire = BytesMut::new();
        client.seal(&message, &mut wire).unwrap();
        assert_eq!(wire[..4], (16u32 * 1024 * 1024).to_le_bytes());
        assert_eq!(wire.len(), 4 + 16 * 1024 * 1024);
        assert_eq!(open_all(&mut server, wire), [&message[..]]);
    }
}

#[test]
fn peers_with_different_frame_sizes_understand_each_other() {
    let key = key_data();
    let mut big =
        Protector::new(RecordProtocol::Aes128GcmRekey, &key, Side::Client, 1 << 20).unwrap();
    let mut small =
        Protector::new(RecordProtocol::Aes128GcmRekey, &key, Side::Server, 1024).unwrap();
    let message = pattern(300_000);

    let mut wire = BytesMut::new();
    big.seal(&message, &mut wire).unwrap();
    let opened = open_all(&mut small, wire);
    assert_eq!(opened.len(), 1, "one frame above the receiver's own size");
    assert_eq!(opened.concat(), message);

    let mut wire = BytesMut::new();
    small.seal(&message, &mut wire).unwrap();
    let opened = open_all(&mut big, wire);
    assert_eq!(opened.len(), message.len().div_ceil(1004));
    assert_eq!(opened.concat(), message);
}

#[test]
fn frames_arrive_in_pieces_and_together() {
    let (mut client, mut server) = pair(RecordProtocol::Aes128Gcm, 1024);
    let messages = [pattern(5), pattern(2000), Vec::new(), pattern(1)];
    let mut wire = BytesMut::new();
    for message in &messages {
        client.seal(message, &mut wire).unwrap();
    }
    let wire = wire.freeze();

    // One byte at a time: nothing until a frame is whole.
    let mut input = BytesMut::new();
    let mut opened = Vec::new();
    for byte in wire.iter() {
        input.put_u8(*byte);
        while let Some(plaintext) = server.open(&mut input).unwrap() {
            opened.push(plaintext);
        }
    }
    assert!(input.is_empty());
    assert_eq!(opened.concat(), messages.concat());
    // 5, 1004 + 996, empty, 1.
    assert_eq!(opened.len(), 5);

    // All at once on a fresh pair.
    let (mut client, mut server) = pair(RecordProtocol::Aes128Gcm, 1024);
    let mut all = BytesMut::new();
    for message in &messages {
        client.seal(message, &mut all).unwrap();
    }
    assert_eq!(open_all(&mut server, all).concat(), messages.concat());
}

#[test]
fn partial_input_needs_more() {
    let (mut client, mut server) = pair(RecordProtocol::Aes128Gcm, 1024);
    let mut wire = BytesMut::new();
    client.seal(b"hello", &mut wire).unwrap();
    for cut in [0, 3, 4, 7, 8, wire.len() - 1] {
        let mut part = BytesMut::from(&wire[..cut]);
        assert_eq!(server.open(&mut part), Ok(None), "cut at {cut}");
        assert_eq!(part.len(), cut, "nothing consumed");
    }
    assert_eq!(server.open(&mut wire).unwrap().unwrap(), &b"hello"[..]);
}

#[test]
fn tampering_is_refused() {
    for protocol in PROTOCOLS {
        let seal = |client: &mut Protector| {
            let mut wire = BytesMut::new();
            client.seal(b"secret message", &mut wire).unwrap();
            wire
        };

        // Any flipped byte after the header: ciphertext or tag.
        let (mut client, _) = pair(protocol, 16 * 1024);
        let wire = seal(&mut client);
        for at in [8, 15, wire.len() - 16, wire.len() - 1] {
            let (_, mut server) = pair(protocol, 16 * 1024);
            let mut bad = wire.clone();
            bad[at] ^= 1;
            assert_eq!(
                server.open(&mut bad),
                Err(RecordError::Authentication),
                "byte {at}"
            );
            assert!(bad.is_empty(), "the bad frame is removed");
        }

        // A different message type, as soon as the header is in.
        let (_, mut server) = pair(protocol, 16 * 1024);
        let mut bad = BytesMut::from(&wire[..8]);
        bad[4] = 7;
        assert_eq!(server.open(&mut bad), Err(RecordError::MessageType(7)));
        assert_eq!(
            RecordError::MessageType(7).to_string(),
            "unexpected ALTS frame message type 7"
        );

        // A shorter length: the frame ends early and fails authentication.
        let (_, mut server) = pair(protocol, 16 * 1024);
        let mut bad = wire.clone();
        bad[0] -= 1;
        assert_eq!(server.open(&mut bad), Err(RecordError::Authentication));
        // What is left is the old frame's last byte.
        assert_eq!(bad.len(), 1);

        // A frame sealed with the wrong counter: replayed or reordered.
        let (mut client, mut server) = pair(protocol, 16 * 1024);
        let _first = seal(&mut client);
        let mut second = seal(&mut client);
        assert_eq!(server.open(&mut second), Err(RecordError::Authentication));
    }
}

#[test]
fn impossible_lengths_fail_at_once() {
    let (_, mut server) = pair(RecordProtocol::Aes128Gcm, 1024);
    let mut input = BytesMut::new();
    input.put_u32_le(16 * 1024 * 1024 + 1);
    assert_eq!(
        server.open(&mut input),
        Err(RecordError::FrameTooLarge(16 * 1024 * 1024 + 1))
    );
    assert_eq!(
        RecordError::FrameTooLarge(16 * 1024 * 1024 + 1).to_string(),
        "ALTS frame length 16777217 is above the limit of 16777216"
    );

    let mut input = BytesMut::new();
    input.put_u32_le(u32::MAX);
    assert!(matches!(
        server.open(&mut input),
        Err(RecordError::FrameTooLarge(_))
    ));

    for length in [0, 4, 19] {
        let mut input = BytesMut::new();
        input.put_u32_le(length);
        assert_eq!(
            server.open(&mut input),
            Err(RecordError::FrameTooShort(length as usize))
        );
    }
    assert_eq!(
        RecordError::FrameTooShort(4).to_string(),
        "ALTS frame length 4 is too short for a sealed frame"
    );
    assert_eq!(
        RecordError::Authentication.to_string(),
        "ALTS frame failed authentication"
    );
}

#[test]
fn the_counter_never_wraps() {
    for (protocol, last) in [
        (RecordProtocol::Aes128Gcm, (1u64 << 40) - 1),
        (RecordProtocol::Aes128GcmRekey, u64::MAX),
    ] {
        let (mut client, mut server) = pair(protocol, 1024);
        client.set_counters(last - 1, last - 1);
        server.set_counters(last - 1, last - 1);

        // The second-to-last value seals and opens.
        let mut wire = BytesMut::new();
        client.seal(b"one", &mut wire).unwrap();
        assert_eq!(open_all(&mut server, wire), [&b"one"[..]]);

        // The last value fails: moving past it would wrap. The frame is not
        // emitted.
        let mut wire = BytesMut::from(&b"kept"[..]);
        assert_eq!(
            client.seal(b"two", &mut wire),
            Err(RecordError::CounterOverflow)
        );
        assert_eq!(&wire[..], b"kept");
        // And every later frame fails.
        assert_eq!(
            client.seal(b"three", &mut wire),
            Err(RecordError::CounterOverflow)
        );
        assert_eq!(
            RecordError::CounterOverflow.to_string(),
            "ALTS frame counter ran out; the connection must be closed"
        );

        // Opening runs out the same way, at a peer that seals at the last
        // value without checking: the frame is refused, and so is every later
        // one.
        let mut peer = pair(protocol, 1024).0;
        peer.set_counters(last, 0);
        let mut sealed = BytesMut::new();
        peer.seal_frame_ignoring_overflow(b"x", &mut sealed);
        assert_eq!(server.open(&mut sealed), Err(RecordError::CounterOverflow));
        let mut more = BytesMut::new();
        peer.seal_frame_ignoring_overflow(b"y", &mut more);
        assert_eq!(server.open(&mut more), Err(RecordError::CounterOverflow));
    }
}

impl Protector {
    /// Seals one frame at the current counter value even when moving past it
    /// overflows, as a peer that doesn't check would.
    fn seal_frame_ignoring_overflow(&mut self, plaintext: &[u8], out: &mut BytesMut) {
        let counter = *self.seal.counter.value().expect("not exhausted yet");
        let start = out.len();
        out.put_u32_le((TYPE_FIELD + plaintext.len() + TAG) as u32);
        out.put_u32_le(MESSAGE_TYPE);
        out.put_slice(plaintext);
        let tag = self.seal.crypter.seal(&counter, &mut out[start + HEADER..]);
        out.put_slice(tag.as_ref());
    }
}

#[test]
fn rekeys_at_the_boundary() {
    // Around 2^16 frames the rekeying variant derives a new key; both sides
    // must agree on it, and frames on either side of it differ in key.
    let (mut client, mut server) = pair(RecordProtocol::Aes128GcmRekey, 1024);
    client.set_counters(65534, 0);
    server.set_counters(0, 65534);
    let mut wire = BytesMut::new();
    for i in 0u8..4 {
        client.seal(&[i; 10], &mut wire).unwrap();
    }
    let opened = open_all(&mut server, wire);
    assert_eq!(opened, (0u8..4).map(|i| vec![i; 10]).collect::<Vec<_>>());

    // A receiver that skipped the rekey can't open the next key's frames.
    let (mut client, mut server) = pair(RecordProtocol::Aes128GcmRekey, 1024);
    client.set_counters(65536, 0);
    server.set_counters(0, 65536);
    let mut wire = BytesMut::new();
    client.seal(b"after", &mut wire).unwrap();
    let mut copy = wire.clone();
    assert_eq!(open_all(&mut server, wire), [&b"after"[..]]);
    let (_, mut stale) = pair(RecordProtocol::Aes128GcmRekey, 1024);
    stale.set_counters(0, 65535);
    assert_eq!(stale.open(&mut copy), Err(RecordError::Authentication));
}

#[test]
fn debug_leaves_out_the_keys() {
    let (client, _) = pair(RecordProtocol::Aes128Gcm, 1024);
    assert_eq!(
        format!("{client:?}"),
        "Protector { protocol: Aes128Gcm, side: Client, max_frame_size: 1024, .. }"
    );
}

/// One case from `tests/data/record_vectors.txt`.
struct Vector {
    name: String,
    protocol: RecordProtocol,
    sender: Side,
    key: Vec<u8>,
    max_frame_size: usize,
    first_counter: u64,
    plaintext: Vec<u8>,
    frames: Vec<u8>,
}

fn unhex(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2), "odd hex length");
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn vectors() -> Vec<Vector> {
    let text = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/record_vectors.txt"
    ));
    let mut out = Vec::new();
    for block in text.split("\n\n") {
        let fields: std::collections::HashMap<&str, &str> = block
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
            .map(|line| line.split_once(" = ").expect("name = value"))
            .collect();
        if fields.is_empty() {
            continue;
        }
        out.push(Vector {
            name: fields["name"].to_owned(),
            protocol: fields["protocol"].parse().unwrap(),
            sender: match fields["sender"] {
                "client" => Side::Client,
                "server" => Side::Server,
                other => panic!("unknown sender {other}"),
            },
            key: unhex(fields["key"]),
            max_frame_size: fields["max_frame_size"].parse().unwrap(),
            first_counter: fields["first_counter"].parse().unwrap(),
            plaintext: unhex(fields["plaintext"]),
            frames: unhex(fields["frames"]),
        });
    }
    out
}

#[test]
fn matches_the_independent_vectors() {
    let vectors = vectors();
    assert_eq!(vectors.len(), 14);
    for v in vectors {
        // Sealing gives the generator's bytes exactly.
        let mut sender = Protector::new(v.protocol, &v.key, v.sender, v.max_frame_size).unwrap();
        sender.set_counters(v.first_counter, 0);
        let mut wire = BytesMut::new();
        sender.seal(&v.plaintext, &mut wire).unwrap();
        assert_eq!(&wire[..], &v.frames[..], "{}: sealed frames", v.name);

        // The peer opens them.
        let mut receiver =
            Protector::new(v.protocol, &v.key, v.sender.peer(), v.max_frame_size).unwrap();
        receiver.set_counters(0, v.first_counter);
        let opened = open_all(&mut receiver, BytesMut::from(&v.frames[..]));
        assert_eq!(opened.concat(), v.plaintext, "{}: opened plaintext", v.name);
    }
}
