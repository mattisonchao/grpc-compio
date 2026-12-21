use super::*;

#[test]
fn decode_buf_stops_at_the_message_end() {
    let mut wire = BytesMut::from(&b"hello|next"[..]);
    {
        let mut msg = DecodeBuf::new(&mut wire, 5);
        assert_eq!(msg.remaining(), 5);
        assert_eq!(msg.chunk(), b"hello");
        assert_eq!(msg.get_u8(), b'h');
        assert_eq!(msg.copy_to_bytes(3), &b"ell"[..]);
        assert_eq!(msg.chunk(), b"o");
        msg.advance(1);
        assert!(!msg.has_remaining());
        assert!(msg.chunk().is_empty());
    }
    assert_eq!(&wire[..], b"|next");
}

#[test]
#[should_panic(expected = "only 2 left")]
fn decode_buf_refuses_to_read_past_the_message() {
    let mut wire = BytesMut::from(&b"abcdef"[..]);
    let mut msg = DecodeBuf::new(&mut wire, 2);
    msg.advance(3);
}

#[test]
fn encode_buf_appends_to_the_frame() {
    let mut frame = BytesMut::from(&b">>"[..]);
    {
        let mut out = EncodeBuf::new(&mut frame);
        out.reserve(1024);
        assert!(out.chunk_mut().len() >= 1024);
        out.put_slice(b"ab");
        out.put_u16(0x6364);
        out.put_bytes(b'!', 2);
        out.put(&b"--"[..]);
    }
    assert_eq!(&frame[..], b">>abcd!!--");
    assert!(frame.capacity() >= 1024);
}
