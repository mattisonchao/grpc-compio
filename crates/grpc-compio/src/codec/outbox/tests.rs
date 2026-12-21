use bytes::Buf;

use super::*;

fn drain(chunk: Chunk) -> Vec<u8> {
    let mut chunk = chunk;
    chunk.copy_to_bytes(chunk.remaining()).to_vec()
}

#[test]
fn small_messages_go_out_together() {
    let mut outbox = Outbox::default();
    assert_eq!(outbox.next_len(), None);
    outbox.push(Bytes::from_static(b"ab"), false).unwrap();
    outbox.push(Bytes::new(), false).unwrap();
    outbox.push(Bytes::from_static(b"z"), true).unwrap();
    assert_eq!(outbox.queued(), 18);
    assert_eq!(outbox.next_len(), Some(18));
    let all = drain(outbox.pop().unwrap());
    assert_eq!(
        all,
        [
            0, 0, 0, 0, 2, b'a', b'b', 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, b'z'
        ]
    );
    assert!(outbox.is_empty());
    assert!(outbox.pop().is_none());
}

#[test]
fn large_message_keeps_its_place_and_buffer() {
    let mut outbox = Outbox::default();
    let large = Bytes::from(vec![7; COPY_LIMIT + 1]);
    outbox.push(Bytes::from_static(b"1"), false).unwrap();
    outbox.push(large.clone(), false).unwrap();
    outbox.push(Bytes::from_static(b"2"), false).unwrap();
    assert_eq!(drain(outbox.pop().unwrap()), [0, 0, 0, 0, 1, b'1']);
    let mut chunk = outbox.pop().unwrap();
    assert_eq!(chunk.remaining(), PREFIX_LEN + large.len());
    chunk.advance(PREFIX_LEN);
    // The message itself, not a copy.
    assert_eq!(chunk.chunk().as_ptr(), large.as_ptr());
    assert_eq!(drain(outbox.pop().unwrap()), [0, 0, 0, 0, 1, b'2']);
    assert!(outbox.is_empty());
}

#[test]
fn fills_up_at_the_limit() {
    let mut outbox = Outbox::default();
    let mut pushed = 0;
    while !outbox.is_full() {
        outbox.push(Bytes::new(), false).unwrap();
        pushed += 1;
    }
    assert_eq!(pushed, QUEUE_LIMIT.div_ceil(PREFIX_LEN));
    assert!(outbox.pop().is_some());
    assert!(!outbox.is_full() && outbox.is_empty());
    outbox.push(Bytes::new(), false).unwrap();
    outbox.clear();
    assert!(outbox.is_empty() && outbox.pop().is_none());
}
