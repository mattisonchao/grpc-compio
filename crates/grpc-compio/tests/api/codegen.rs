//! What generated code uses: response streams boxed as messages with
//! options, and codecs with their message types named.

use futures_util::{StreamExt, stream};
use grpc_compio::codec::{Codec, Outgoing, ProstCodec, WriteOptions};
use grpc_compio::codegen::{BoxStream, box_stream, codec_for};
use grpc_compio::{Code, Status, rt};

/// A stream of plain messages becomes messages with default options; its
/// size hint and errors pass through.
#[test]
fn a_boxed_stream_of_messages_has_default_options() {
    rt::test(|| async {
        let items = [Ok(1u32), Ok(2), Err(Status::internal("stop"))];
        let mut boxed: BoxStream<Outgoing<u32>> = box_stream(stream::iter(items));
        assert_eq!(boxed.size_hint(), (3, Some(3)));
        for want in [1, 2] {
            let (message, options) = boxed.next().await.unwrap().unwrap().into_parts();
            assert_eq!(message, want);
            assert!(!options.is_last_message());
        }
        let err = boxed.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::Internal);
        assert!(boxed.next().await.is_none());
    });
}

/// A stream of messages with options keeps their options.
#[test]
fn a_boxed_stream_with_options_keeps_them() {
    rt::test(|| async {
        let last = WriteOptions::new().last_message(true);
        let items = [Ok::<_, Status>(Outgoing::new(7u32, last))];
        let mut boxed: BoxStream<Outgoing<u32>> = box_stream(stream::iter(items));
        let (message, options) = boxed.next().await.unwrap().unwrap().into_parts();
        assert_eq!(message, 7);
        assert!(options.is_last_message());
    });
}

/// `codec_for` hands back the codec it was given, its types fixed.
#[test]
fn codec_for_returns_the_codec() {
    let mut codec = codec_for::<_, String, String>(ProstCodec::<String, String>::default());
    let _ = (codec.encoder(), codec.decoder());
}
