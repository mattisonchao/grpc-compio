//! Router and service interceptors, write options, and shed calls.

use super::*;

#[test]
fn router_interceptors_wrap_the_fallback_and_a_services_own_wraps_it_alone() {
    struct Fallback;
    impl Service for Fallback {
        fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
            std::future::ready(Status::not_found(call.path().to_owned()))
        }
    }
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .add_service(InterceptedService::new(
                Svc(log.clone()),
                Mark("svc", log.clone()),
            ))
            .fallback(Fallback)
            .interceptor(Mark("all", log.clone()));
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

/// A call to a method its service doesn't know goes through the
/// interceptors to the service; one to a service the server doesn't know is
/// answered before them.
#[test]
fn an_unknown_method_reaches_the_interceptors_and_an_unknown_service_does_not() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .interceptor(Mark("all", log.clone()))
            .add_service(Svc(log.clone()));
        let server = serve(router).await;
        let c = client(server.addr);
        for (path, passed) in [
            ("/test.Svc/Nope", &["all>", "handler", "all<"][..]),
            ("/other.Svc/M", &[]),
        ] {
            let err = c
                .unary(Request::new(msg("hi")), path, Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unimplemented, "{path}: {err:?}");
            assert_eq!(log.take(), passed, "{path}");
        }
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
            .interceptor(Tagging(log.clone()))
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

/// A call the server sheds for overload never reaches an interceptor: it ends
/// `RESOURCE_EXHAUSTED` before the interceptors, as before authorization.
#[test]
fn a_shed_call_never_reaches_the_interceptors() {
    rt::test(|| async {
        let log = Log::default();
        let router = Server::builder()
            .load_shed(grpc_compio::server::LoadShed::new().concurrency_limit(1))
            .interceptor(Mark("interceptor", log.clone()))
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
        assert_eq!(*log.borrow(), ["interceptor>"], "only the running call");
        drop(busy);
        server.shutdown().await;
    });
}
