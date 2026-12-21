//! Against a raw h2 server: mixed compressed and plain responses, encodings not accepted, and response bombs.

use super::*;

#[test]
fn response_stream_mixes_compressed_and_plain_messages() {
    rt::test(|| async {
        let addr = raw_server(|_, _| async {
            Reply::ok(vec![
                (true, gzip(&msg("one").encode_to_vec())),
                (false, msg("two").encode_to_vec()),
                (true, gzip(&msg("three").encode_to_vec())),
            ])
            .header("grpc-encoding", "gzip")
        })
        .await;
        let r = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .server_streaming(Request::new(msg("")), "/test.Raw/Split", Codec::default())
            .await
            .unwrap();
        assert_eq!(
            collect(r.into_inner()).await.unwrap(),
            ["one", "two", "three"]
        );
    });
}

#[test]
fn response_in_an_encoding_not_accepted_is_refused() {
    rt::test(|| async {
        let addr = raw_server(|_, _| async {
            Reply::ok(vec![(true, gzip(&msg("x").encode_to_vec()))]).header("grpc-encoding", "gzip")
        })
        .await;
        // gzip isn't accepted: the response's grpc-encoding is refused.
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Zstd)
            .unary(Request::new(msg("")), "/test.Raw/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Internal, "{err:?}");
        assert!(
            err.metadata().get("grpc-accept-encoding").is_none(),
            "only a server lists what it accepts: {err:?}"
        );
        // An encoding no one knows: the same.
        let addr = raw_server(|_, _| async {
            Reply::ok(vec![(true, b"x".to_vec())]).header("grpc-encoding", "snappy")
        })
        .await;
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .unary(Request::new(msg("")), "/test.Raw/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Internal, "{err:?}");
        let addr =
            raw_server(|_, _| async { Reply::ok(vec![(true, gzip(&msg("x").encode_to_vec()))]) })
                .await;
        // A compressed message with no grpc-encoding.
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .unary(Request::new(msg("")), "/test.Raw/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Internal);
    });
}

#[test]
fn response_compression_bomb_is_resource_exhausted() {
    rt::test(|| async {
        let bomb = gzip(&msg(&"\0".repeat(16 << 20)).encode_to_vec());
        let addr = raw_server(move |_, _| {
            let bomb = bomb.clone();
            async move { Reply::ok(vec![(true, bomb)]).header("grpc-encoding", "gzip") }
        })
        .await;
        // The default limit, 4 MiB.
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .unary(Request::new(msg("")), "/test.Raw/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        // A limit of its own.
        let err = client(addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .max_decoding_message_size(1 << 20)
            .server_streaming(Request::new(msg("")), "/test.Raw/Split", Codec::default())
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
    });
}
