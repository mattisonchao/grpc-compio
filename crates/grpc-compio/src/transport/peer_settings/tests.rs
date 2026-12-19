use super::*;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() as u32).to_be_bytes();
    let mut out = vec![len[1], len[2], len[3], kind, flags];
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn settings(entries: &[(u16, u32)]) -> Vec<u8> {
    let mut payload = Vec::new();
    for (id, value) in entries {
        payload.extend_from_slice(&id.to_be_bytes());
        payload.extend_from_slice(&value.to_be_bytes());
    }
    frame(SETTINGS, 0, 0, &payload)
}

fn settings_ack() -> Vec<u8> {
    frame(SETTINGS, ACK, 0, &[])
}

/// Bytes that look like a SETTINGS frame that would set the header list
/// size to 1, inside a DATA frame's payload.
fn data_that_looks_like_settings() -> Vec<u8> {
    frame(0x0, 0, 1, &settings(&[(MAX_HEADER_LIST_SIZE, 1)]))
}

/// Feeds `input` in pieces of `step` bytes; gives back what h2 reads.
fn feed(reader: &mut PeerSettings, input: &[u8], step: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for piece in input.chunks(step) {
        if reader.rewrites() {
            reader.read(piece, Some(&mut out));
        } else {
            reader.read(piece, None);
            out.extend_from_slice(piece);
        }
    }
    out
}

#[test]
fn notes_the_header_list_size_however_the_bytes_are_split() {
    let mut input = settings(&[(0x3, 100), (MAX_HEADER_LIST_SIZE, 16_384)]);
    input.extend(data_that_looks_like_settings());
    input.extend(settings_ack());
    for step in 1..=input.len() {
        let mut reader = PeerSettings::new(Direction::ToClient, None);
        let out = feed(&mut reader, &input, step);
        assert_eq!(out, input, "step {step}");
        assert_eq!(reader.max_header_list_size(), Some(16_384), "step {step}");
    }
}

#[test]
fn a_server_skips_the_client_preface() {
    let mut input = PREFACE.to_vec();
    input.extend(settings(&[(MAX_HEADER_LIST_SIZE, 8192)]));
    for step in 1..=input.len() {
        let mut reader = PeerSettings::new(Direction::ToServer, None);
        feed(&mut reader, &input, step);
        assert_eq!(reader.max_header_list_size(), Some(8192), "step {step}");
    }
}

#[test]
fn a_later_settings_frame_changes_the_size() {
    let mut reader = PeerSettings::new(Direction::ToClient, None);
    reader.read(&settings(&[]), None);
    assert_eq!(reader.max_header_list_size(), None);
    reader.read(&settings(&[(MAX_HEADER_LIST_SIZE, 4096)]), None);
    reader.read(&settings(&[(MAX_HEADER_LIST_SIZE, 65_536)]), None);
    assert_eq!(reader.max_header_list_size(), Some(65_536));
}

#[test]
fn without_a_cap_nothing_changes() {
    let reader = PeerSettings::new(Direction::ToClient, None);
    assert!(!reader.rewrites());
}

#[test]
fn a_cap_goes_into_the_first_settings_and_caps_what_the_peer_offers() {
    let mut input = settings(&[(HEADER_TABLE_SIZE, 65_536), (0x4, 1 << 20)]);
    input.extend(data_that_looks_like_settings());
    input.extend(settings_ack());
    input.extend(settings(&[
        (HEADER_TABLE_SIZE, 100),
        (HEADER_TABLE_SIZE, 9000),
    ]));
    let mut want = settings(&[
        (HEADER_TABLE_SIZE, 1024),
        (HEADER_TABLE_SIZE, 1024),
        (0x4, 1 << 20),
    ]);
    want.extend(data_that_looks_like_settings());
    want.extend(settings_ack());
    want.extend(settings(&[
        (HEADER_TABLE_SIZE, 100),
        (HEADER_TABLE_SIZE, 1024),
    ]));
    for step in 1..=input.len() {
        let mut reader = PeerSettings::new(Direction::ToClient, Some(1024));
        assert!(reader.rewrites());
        assert_eq!(feed(&mut reader, &input, step), want, "step {step}");
    }
}

#[test]
fn a_cap_reaches_a_peer_that_offers_no_table_size() {
    let mut input = PREFACE.to_vec();
    input.extend(settings(&[]));
    let mut want = PREFACE.to_vec();
    want.extend(settings(&[(HEADER_TABLE_SIZE, 0)]));
    for step in 1..=input.len() {
        let mut reader = PeerSettings::new(Direction::ToServer, Some(0));
        assert_eq!(feed(&mut reader, &input, step), want, "step {step}");
    }
}

#[test]
fn a_settings_frame_of_a_bad_length_passes_as_it_came() {
    let mut input = frame(SETTINGS, ACK, 0, &[]);
    input.extend(frame(SETTINGS, 0, 0, &[0, 1, 0, 0]));
    // An ACK takes no cap, and the bad frame keeps its length once grown:
    // h2 refuses it either way.
    let mut want = frame(SETTINGS, ACK, 0, &[]);
    let mut grown = frame(SETTINGS, 0, 0, &[0, 1, 0, 0, 0, 7, 0, 1, 0, 0]);
    // The cap entry first, then the peer's four bytes.
    grown[9..].copy_from_slice(&[0, 1, 0, 0, 0, 7, 0, 1, 0, 0]);
    want.extend(grown);
    let mut reader = PeerSettings::new(Direction::ToClient, Some(7));
    assert_eq!(feed(&mut reader, &input, 1), want);
}

#[test]
fn a_header_list_size_can_be_announced_in_place_of_h2s() {
    let mut input = PREFACE.to_vec();
    input.extend(settings(&[(0x3, 100), (MAX_HEADER_LIST_SIZE, 65_536)]));
    input.extend(data_that_looks_like_settings());
    let mut want = PREFACE.to_vec();
    want.extend(settings(&[(0x3, 100), (MAX_HEADER_LIST_SIZE, 16_384)]));
    want.extend(data_that_looks_like_settings());
    for step in 1..=input.len() {
        let mut writer = PeerSettings::new(Direction::ToServer, None).announcing(65_536, 16_384);
        assert!(writer.rewrites());
        assert!(!writer.past_first_settings());
        assert_eq!(feed(&mut writer, &input, step), want, "step {step}");
        assert!(writer.past_first_settings(), "step {step}");
    }
}

#[test]
fn the_first_settings_is_past_only_once_whole() {
    let mut writer = PeerSettings::new(Direction::ToClient, None).announcing(2, 1);
    let first = settings(&[(MAX_HEADER_LIST_SIZE, 2)]);
    let mut out = Vec::new();
    writer.read(&first[..first.len() - 1], Some(&mut out));
    assert!(!writer.past_first_settings());
    writer.read(&first[first.len() - 1..], Some(&mut out));
    assert!(writer.past_first_settings());
    assert_eq!(out, settings(&[(MAX_HEADER_LIST_SIZE, 1)]));
    // An empty SETTINGS counts too.
    let mut writer = PeerSettings::new(Direction::ToClient, Some(0));
    writer.read(&settings(&[]), Some(&mut out));
    assert!(writer.past_first_settings());
}

#[test]
fn the_same_size_announces_nothing_new() {
    assert!(
        !PeerSettings::new(Direction::ToClient, None)
            .announcing(5, 5)
            .rewrites()
    );
}
