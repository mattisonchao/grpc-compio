use super::*;

const HEADERS: u8 = 0x1;
const PADDED: u8 = 0x8;
const CANCEL: u32 = 0x8;
/// HTTP/2's initial stream window.
const WINDOW: u32 = 65_535;

fn frame(ty: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut out = vec![(len >> 16) as u8, (len >> 8) as u8, len as u8, ty, flags];
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn reset(stream: u32) -> Vec<u8> {
    frame(RST_STREAM, 0, stream, &CANCEL.to_be_bytes())
}

/// `bytes` through a fresh [`LateData`] in reads of `size`, each read
/// after the bytes the last one held back, as `PingWatch` does: what goes
/// on to h2, and the answer.
fn through(late: &mut LateData, bytes: &[u8], size: usize) -> (Vec<u8>, Vec<u8>) {
    let mut passed = Vec::new();
    let mut unread = Vec::new();
    for chunk in bytes.chunks(size) {
        let mut read = std::mem::take(&mut unread);
        read.extend_from_slice(chunk);
        let pass = late.filter(&mut read);
        unread = read.split_off(pass);
        passed.extend(read);
    }
    passed.extend(unread);
    let mut answer = Vec::new();
    late.answer(&mut answer);
    (passed, answer)
}

fn hidden(mut frame: Vec<u8>) -> Vec<u8> {
    frame[3] = HIDDEN;
    frame
}

#[test]
fn hides_data_after_the_clients_reset_and_answers_it() {
    let mut bytes = frame(HEADERS, 0x4, 1, &[0x83; 5]);
    bytes.extend(reset(1));
    let late = frame(DATA, END_STREAM, 1, &[]);
    bytes.extend(&late);
    let mut expected = bytes[..bytes.len() - late.len()].to_vec();
    expected.extend(hidden(late));
    let mut answer = Vec::new();
    push_frame(&mut answer, RST_STREAM, 1, STREAM_CLOSED);
    for size in [1, 2, 8, 9, 10, 13, 24, bytes.len()] {
        let mut late = LateData::new(0, MIN_REMEMBERED, WINDOW);
        assert_eq!(
            through(&mut late, &bytes, size),
            (expected.clone(), answer.clone()),
            "reads of {size}"
        );
        assert!(!late.has_answer());
        assert_eq!(late.resets.len(), 0, "the stream ended");
    }
}

#[test]
fn gives_back_padded_data_once_and_answers_each_stream_once() {
    // Padded DATA: its whole payload counts against the window.
    let mut padded = vec![4];
    padded.extend([7; 10]);
    padded.extend([0; 4]);
    let mut bytes = reset(3);
    bytes.extend(frame(DATA, PADDED, 3, &padded));
    bytes.extend(frame(DATA, 0, 3, &[1; 20]));
    let mut late = LateData::new(0, MIN_REMEMBERED, WINDOW);
    late.filter(&mut bytes);
    assert!(late.has_answer());
    let mut answer = Vec::new();
    late.answer(&mut answer);
    let mut expected = Vec::new();
    push_frame(&mut expected, RST_STREAM, 3, STREAM_CLOSED);
    push_frame(&mut expected, WINDOW_UPDATE, 0, (padded.len() + 20) as u32);
    assert_eq!(answer, expected);
    // More DATA on it: bytes back, no second STREAM_CLOSED; its END_STREAM
    // lets it go.
    let mut more = frame(DATA, END_STREAM, 3, &[2; 6]);
    late.filter(&mut more);
    assert_eq!(more[3], HIDDEN);
    let mut answer = Vec::new();
    late.answer(&mut answer);
    let mut expected = Vec::new();
    push_frame(&mut expected, WINDOW_UPDATE, 0, 6);
    assert_eq!(answer, expected);
    assert_eq!(late.resets.len(), 0);
    assert!(!late.has_answer());
}

#[test]
fn leaves_everything_else_as_it_is() {
    let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    bytes.extend(frame(0x4, 0, 0, &[]));
    // DATA on a stream not reset, a reset of another, then DATA whose
    // payload looks like a header of late DATA.
    bytes.extend(frame(HEADERS, 0x4, 1, &[0x83; 5]));
    bytes.extend(reset(3));
    let lookalike = frame(DATA, END_STREAM, 3, &[]);
    bytes.extend(frame(DATA, 0, 1, &lookalike));
    bytes.extend(frame(DATA, END_STREAM, 1, &[9; 30]));
    // A RST_STREAM on stream 0 is the connection's error, not a stream's.
    bytes.extend(frame(RST_STREAM, 0, 0, &CANCEL.to_be_bytes()));
    bytes.extend(frame(DATA, 0, 0, &[1]));
    for size in [1, 5, 9, 24, 25, bytes.len()] {
        let mut late = LateData::new(24, MIN_REMEMBERED, WINDOW);
        assert_eq!(
            through(&mut late, &bytes, size),
            (bytes.clone(), Vec::new()),
            "reads of {size}"
        );
    }
}

#[test]
fn remembers_a_bounded_number_of_resets() {
    const REMEMBERED: usize = 16;
    let mut late = LateData::new(0, REMEMBERED, WINDOW);
    let streams: Vec<u32> = (0..100).map(|i| 2 * i + 1).collect();
    for &stream in &streams {
        late.filter(&mut reset(stream));
        // Again: remembered once.
        late.filter(&mut reset(stream));
    }
    assert_eq!(late.resets.len(), REMEMBERED);
    // The lowest stream ids are forgotten: their DATA goes to h2 as it came.
    let mut old = frame(DATA, 0, streams[0], &[1]);
    late.filter(&mut old);
    assert_eq!(old[3], DATA);
    let last = streams[streams.len() - 1];
    let mut recent = frame(DATA, 0, last, &[1]);
    late.filter(&mut recent);
    assert_eq!(recent[3], HIDDEN);
    // A reset of a lower id than all those remembered isn't remembered.
    late.filter(&mut reset(streams[1]));
    assert_eq!(late.resets.len(), REMEMBERED);
    assert_eq!(late.resets[0].stream, streams[streams.len() - REMEMBERED]);
    // One between them, reset late, still makes the lowest id go.
    let lowest = late.resets[0].stream;
    late.filter(&mut reset(lowest + 1));
    assert_eq!(late.resets.len(), REMEMBERED);
    assert_eq!(late.resets[0].stream, lowest + 1);
}

#[test]
fn splits_a_large_debt_into_window_updates() {
    let mut late = LateData::new(0, MIN_REMEMBERED, WINDOW);
    late.owed = MAX_INCREMENT + 5;
    let mut answer = Vec::new();
    late.answer(&mut answer);
    let mut expected = Vec::new();
    push_frame(&mut expected, WINDOW_UPDATE, 0, MAX_INCREMENT as u32);
    push_frame(&mut expected, WINDOW_UPDATE, 0, 5);
    assert_eq!(answer, expected);
}

/// A burst of resets well past the old bound of 16, all before any late
/// DATA, in any order: each stream's DATA is still hidden and answered.
#[test]
fn a_burst_of_resets_before_their_late_data() {
    let mut late = LateData::new(0, MIN_REMEMBERED, WINDOW);
    let streams: Vec<u32> = (0..64).map(|i| 2 * i + 1).rev().collect();
    let mut bytes = Vec::new();
    for &stream in &streams {
        bytes.extend(reset(stream));
    }
    for &stream in &streams {
        bytes.extend(frame(DATA, END_STREAM, stream, &[3; 2]));
    }
    late.filter(&mut bytes);
    let data = &bytes[streams.len() * 13..];
    for (i, chunk) in data.chunks(11).enumerate() {
        assert_eq!(chunk[3], HIDDEN, "DATA {i}");
    }
    let mut answer = Vec::new();
    late.answer(&mut answer);
    let mut expected = Vec::new();
    for &stream in streams.iter().rev() {
        push_frame(&mut expected, RST_STREAM, stream, STREAM_CLOSED);
    }
    push_frame(&mut expected, WINDOW_UPDATE, 0, 2 * streams.len() as u32);
    assert_eq!(answer, expected);
    assert!(late.resets.is_empty(), "every stream ended");
}

/// An END_STREAM DATA after the answer lets the stream go at once.
#[test]
fn forgets_a_stream_that_ends_after_its_answer() {
    let mut late = LateData::new(0, MIN_REMEMBERED, WINDOW);
    let mut bytes = reset(5);
    // Stream 7 is reset too, with no DATA after it: it stays.
    bytes.extend(reset(7));
    bytes.extend(frame(DATA, 0, 5, &[1; 3]));
    late.filter(&mut bytes);
    late.answer(&mut Vec::new());
    assert_eq!(late.resets.len(), 2);
    late.filter(&mut frame(DATA, END_STREAM, 5, &[]));
    assert_eq!(late.resets.len(), 1);
    assert_eq!(late.resets[0].stream, 7);
    assert!(!late.has_answer(), "an empty DATA owes nothing");
}

/// Each reset stream hides at most a stream window of DATA: past it, the
/// DATA and everything after it on the stream go to h2 as they came, for
/// h2's flow control to judge.
#[test]
fn hides_at_most_a_window_on_each_stream() {
    const SMALL: u32 = 100;
    let mut late = LateData::new(0, MIN_REMEMBERED, SMALL);
    let mut bytes = reset(1);
    bytes.extend(reset(3));
    // Exactly the window on stream 1, in two frames, is hidden.
    let within = [frame(DATA, 0, 1, &[1; 60]), frame(DATA, 0, 1, &[1; 40])];
    for f in &within {
        bytes.extend(f);
    }
    let over = frame(DATA, 0, 1, &[1]);
    let after = frame(DATA, END_STREAM, 1, &[]);
    bytes.extend(&over);
    bytes.extend(&after);
    // Stream 3 keeps its own window.
    let other = frame(DATA, END_STREAM, 3, &[2; 100]);
    bytes.extend(&other);
    let mut expected = reset(1);
    expected.extend(reset(3));
    for f in &within {
        expected.extend(hidden(f.clone()));
    }
    expected.extend(over);
    expected.extend(after);
    expected.extend(hidden(other));
    let mut answer = Vec::new();
    push_frame(&mut answer, RST_STREAM, 3, STREAM_CLOSED);
    push_frame(&mut answer, WINDOW_UPDATE, 0, 200);
    assert_eq!(through(&mut late, &bytes, bytes.len()), (expected, answer));
    assert!(late.resets.is_empty(), "stream 1 forgotten, stream 3 ended");
}
