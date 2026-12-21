//! grpc-compio's client against its server: every encoding on every call kind, compression off unless both sides enable it, refused encodings and request bombs.

use super::*;

// ---------------------------------------------------------------------------
// grpc-compio's client against its server.

/// Accepts and sends every encoding (`Strict` none), and answers with the
/// request's `grpc-encoding` in `x-request-encoding`.
struct Zip;

impl NamedService for Zip {
    const NAME: &'static str = "test.Zip";
}

fn with_request_encoding<T>(metadata: &grpc_compio::metadata::MetadataMap, resp: &mut Response<T>) {
    if let Some(e) = metadata.get("grpc-encoding") {
        resp.metadata_mut().insert("x-request-encoding", e.clone());
    }
}

impl Service for Zip {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        for e in ENCODINGS {
            grpc = grpc.accept_compressed(e).send_compressed(e);
        }
        match call.path() {
            "/test.Zip/Echo" => {
                grpc.unary(call, |req| async move {
                    let metadata = req.metadata().clone();
                    let mut resp = Response::new(req.into_inner());
                    with_request_encoding(&metadata, &mut resp);
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Concat" => {
                grpc.client_streaming(call, |req| async move {
                    let metadata = req.metadata().clone();
                    let all = collect(req.into_inner()).await?.concat();
                    let mut resp = Response::new(msg(&all));
                    with_request_encoding(&metadata, &mut resp);
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Split" => {
                grpc.server_streaming(call, |req| async move {
                    let metadata = req.metadata().clone();
                    let words: Vec<Result<Msg, Status>> = req
                        .into_inner()
                        .text
                        .split(' ')
                        .map(|w| Ok(msg(w)))
                        .collect();
                    let mut resp = Response::new(stream::iter(words));
                    with_request_encoding(&metadata, &mut resp);
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Upper" => {
                grpc.streaming(call, |req| async move {
                    let metadata = req.metadata().clone();
                    let s = req.into_inner();
                    let mut resp = Response::new(s.map(|m| m.map(|m| msg(&m.text.to_uppercase()))));
                    with_request_encoding(&metadata, &mut resp);
                    Ok(resp)
                })
                .await
            }
            "/test.Zip/Strict" => {
                Grpc::new(Codec::default())
                    .unary(
                        call,
                        |req| async move { Ok(Response::new(req.into_inner())) },
                    )
                    .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

#[test]
fn every_encoding_on_every_call_kind() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        for encoding in ENCODINGS {
            let c = client(server.addr)
                .send_compressed(encoding)
                .accept_compressed(encoding);
            let name = encoding.as_str();
            let check = |metadata: &grpc_compio::metadata::MetadataMap| {
                assert_eq!(metadata.get("grpc-encoding").unwrap(), name);
                assert_eq!(metadata.get("x-request-encoding").unwrap(), name);
            };

            // Large enough that compression matters.
            let long = "abc ".repeat(10_000);
            let r = c
                .unary(Request::new(msg(&long)), "/test.Zip/Echo", Codec::default())
                .await
                .unwrap();
            check(r.metadata());
            assert_eq!(r.into_inner().text, long);

            let words = stream::iter(["a", "b", "c"].map(msg));
            let r = c
                .client_streaming(Request::new(words), "/test.Zip/Concat", Codec::default())
                .await
                .unwrap();
            check(r.metadata());
            assert_eq!(r.into_inner().text, "abc");

            let r = c
                .server_streaming(
                    Request::new(msg("x y z")),
                    "/test.Zip/Split",
                    Codec::default(),
                )
                .await
                .unwrap();
            check(r.metadata());
            assert_eq!(collect(r.into_inner()).await.unwrap(), ["x", "y", "z"]);

            let words = stream::iter(["p", "q"].map(msg));
            let r = c
                .streaming(Request::new(words), "/test.Zip/Upper", Codec::default())
                .await
                .unwrap();
            check(r.metadata());
            assert_eq!(collect(r.into_inner()).await.unwrap(), ["P", "Q"]);
        }
        server.shutdown().await;
    });
}

#[test]
fn compression_is_off_unless_both_sides_enable_it() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        // The client accepts nothing: the server answers plain.
        let r = client(server.addr)
            .unary(Request::new(msg("hi")), "/test.Zip/Echo", Codec::default())
            .await
            .unwrap();
        assert!(r.metadata().get("grpc-encoding").is_none());
        assert!(r.metadata().get("x-request-encoding").is_none());
        // The server sends nothing on `Strict`: plain, though the client
        // accepts gzip.
        let r = client(server.addr)
            .accept_compressed(CompressionEncoding::Gzip)
            .unary(
                Request::new(msg("hi")),
                "/test.Zip/Strict",
                Codec::default(),
            )
            .await
            .unwrap();
        assert!(r.metadata().get("grpc-encoding").is_none());
        assert_eq!(r.into_inner().text, "hi");
        server.shutdown().await;
    });
}

#[test]
fn server_refuses_an_encoding_it_does_not_accept() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        let err = client(server.addr)
            .send_compressed(CompressionEncoding::Zstd)
            .unary(
                Request::new(msg("hi")),
                "/test.Zip/Strict",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        assert_eq!(
            err.metadata().get("grpc-accept-encoding").unwrap(),
            "identity"
        );
        server.shutdown().await;
    });
}

#[test]
fn request_compression_bomb_is_resource_exhausted() {
    rt::test(|| async {
        let server = start(Zip, Server::builder()).await;
        // 16 MiB that compresses to KiBs, over the server's 4 MiB limit.
        let bomb = msg(&"\0".repeat(16 << 20));
        for encoding in ENCODINGS {
            let err = client(server.addr)
                .send_compressed(encoding)
                .unary(
                    Request::new(bomb.clone()),
                    "/test.Zip/Echo",
                    Codec::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::ResourceExhausted, "{encoding}");
        }
        server.shutdown().await;
    });
}
