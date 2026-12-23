//! Router and service layers, an interceptor as a layer, write options, and shed calls.

use super::*;

#[test]
fn router_layers_wrap_the_fallback_and_layered_wraps_one_service() {
    struct Fallback;
    impl Service for Fallback {
        fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
            std::future::ready(Status::not_found(call.path().to_owned()))
        }
    }
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .add_service(Layered::new(Svc(log.clone()), Mark("svc", log.clone())))
            .fallback(Fallback)
            .layer(Mark("all", log.clone()));
        let server = serve(router).await;
        let c = client(server.addr);
        echo(&c, "1", "hi").await.unwrap();
        let err = c
            .unary(Request::new(msg("")), "/other.Svc/M", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        assert_eq!(
            *log.borrow(),
            ["all>", "svc>", "handler", "svc<", "all<", "all>", "all<"]
        );
        server.shutdown().await;
    });
}

/// An interceptor as a server layer checks every call of the router.
#[test]
fn an_interceptor_as_a_layer_checks_every_service() {
    fn check(request: Request<()>) -> Result<Request<()>, Status> {
        match request.metadata().get("authorization") {
            Some(_) => Ok(request),
            None => Err(Status::unauthenticated("no token")),
        }
    }
    struct Other;
    impl NamedService for Other {
        const NAME: &'static str = "test.Other";
    }
    impl Service for Other {
        fn call<'a>(&'a self, _call: Call) -> impl Future<Output = Status> + 'a {
            std::future::ready(Status::ok(""))
        }
    }
    rt::test(|| async {
        let router = Server::builder()
            .layer(grpc_compio::service::InterceptorLayer::new(check))
            .add_service(Svc(Log::default()))
            .add_service(Other);
        let server = serve(router).await;
        let c = client(server.addr);
        for path in ["/test.Svc/Echo", "/test.Other/M"] {
            let err = c
                .unary(Request::new(msg("hi")), path, Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unauthenticated, "{path}");
        }
        let mut req = Request::new(msg("hi"));
        req.metadata_mut()
            .insert("authorization", "Bearer t".parse().unwrap());
        let reply = c.unary(req, "/test.Svc/Echo", Codec::default()).await;
        assert_eq!(reply.unwrap().into_inner().text, "hi");
        server.shutdown().await;
    });
}

/// A response message sent uncompressed by its write options still passes
/// the hooks as plain bytes, and goes out with the compressed flag off; a
/// message sent as the last ends the call once.
#[cfg(feature = "gzip")]
#[test]
fn hooks_see_messages_with_write_options() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .layer(Tagging(log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let mut send = connect(server.addr).await;
        let req = request(
            "/test.Svc/Opts",
            &[("grpc-accept-encoding", "gzip"), ("x-id", "opts")],
        );
        let answer = call(&mut send, req, framed_msg(&msg("go"))).await;
        assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
        let mut data = answer.data.clone();
        let mut got = Vec::new();
        while !data.is_empty() {
            let compressed = data[0] == 1;
            let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
            let body = data.slice(5..5 + len);
            data = data.slice(5 + len..);
            let plain = if compressed {
                use std::io::Read;
                let mut out = Vec::new();
                flate2::read::GzDecoder::new(&body[..])
                    .read_to_end(&mut out)
                    .unwrap();
                Bytes::from(out)
            } else {
                body
            };
            got.push((Msg::decode(plain).unwrap().text, compressed));
        }
        assert_eq!(
            got,
            [
                ("a+out".to_owned(), false),
                ("b+out".to_owned(), true),
                ("c+out".to_owned(), true)
            ]
        );
        assert_eq!(settled(&log, "opts").await, ["end opts Ok"]);
        server.shutdown().await;
    });
}

/// A call the server sheds for overload never reaches a layer: it ends
/// `RESOURCE_EXHAUSTED` before the layers, as before authorization.
#[test]
fn a_shed_call_never_reaches_the_layers() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .load_shed(grpc_compio::server::LoadShed::new().concurrency_limit(1))
            .layer(Mark("layer", log.clone()))
            .add_service(Svc(Log::default()));
        let server = serve(router).await;
        let c = client(server.addr);
        c.inner().ready().await.unwrap();
        // The slot's one running call.
        let busy = {
            let c = c.clone();
            rt::spawn(async move { echo(&c, "busy", "sleep").await })
        };
        rt::timeout(Duration::from_secs(5), async {
            while log.borrow().is_empty() {
                rt::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("the first call starts");
        let err = echo(&c, "shed", "hi").await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted, "{err:?}");
        assert_eq!(*log.borrow(), ["layer>"], "only the running call");
        drop(busy);
        server.shutdown().await;
    });
}
