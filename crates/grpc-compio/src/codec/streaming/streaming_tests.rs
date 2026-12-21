//! `Streaming` over a source of our own: the defaults a source gets, and
//! what `Streaming` reports about itself.

use super::*;
use crate::codec::{BufferSettings, DecodeBuf};

/// Has `left` messages of one byte, then ends; no trailers of its own.
struct Source {
    left: usize,
}

impl MessageSource for Source {
    fn poll_message(&mut self, _: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>> {
        if self.left == 0 {
            return Poll::Ready(Ok(None));
        }
        self.left -= 1;
        Poll::Ready(Ok(Some(Bytes::from_static(b"x"))))
    }

    fn buffered(&self) -> usize {
        self.left
    }

    fn is_end_stream(&self) -> bool {
        false
    }
}

/// Takes each message as its length, with buffers of 123 bytes.
struct Lengths;

impl Decoder for Lengths {
    type Item = usize;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<usize>, Status> {
        let len = bytes::Buf::remaining(src);
        bytes::Buf::advance(src, len);
        Ok(Some(len))
    }

    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::new(123, 456)
    }
}

/// A source without trailers ends with none; `Streaming` shows what is
/// buffered and whether it ended, and ends once its source does.
#[test]
#[cfg_attr(miri, ignore = "starts a compio runtime; Miri has no timerfd")]
fn a_source_without_trailers_and_the_streams_state() {
    crate::rt::test(|| async {
        let mut stream = Streaming::new(Box::new(Source { left: 1 }), Lengths);
        assert_eq!(
            format!("{stream:?}"),
            "Streaming { buffered_bytes: 1, ended: false }"
        );
        assert!(!stream.is_end_stream());
        assert_eq!(stream.message().await.unwrap(), Some(1));
        assert!(stream.trailers().await.unwrap().is_none());
        assert!(stream.is_end_stream());
    });
}

/// A boxed decoder keeps the buffer settings of the decoder it wraps.
#[test]
fn a_boxed_decoder_keeps_its_buffer_settings() {
    let mut boxed: Box<dyn Decoder<Item = usize, Error = Status>> = Box::new(Lengths);
    let settings = DynDecoder(&mut *boxed).buffer_settings();
    assert_eq!(
        format!("{settings:?}"),
        format!("{:?}", BufferSettings::new(123, 456))
    );
}
