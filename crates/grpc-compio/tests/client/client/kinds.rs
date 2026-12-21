//! Every call kind: metadata both ways, errors, client and server streaming, and the server named in each.

use super::*;

#[test]
fn unary_with_metadata_both_ways() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let mut req = Request::new(num(7));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        let resp = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.metadata().get("x-tag").unwrap(), "abc");
        assert_eq!(resp.into_inner().value, 7);
        server.shutdown().await;
    });
}

#[test]
fn error_status_with_metadata() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(err.message(), "bad value");
        assert_eq!(err.metadata().get("x-why").unwrap(), "because");
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Nope", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        server.shutdown().await;
    });
}

#[test]
fn client_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let input = futures_util::stream::iter((1..=10).map(num));
        let resp = c
            .client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 55);
        server.shutdown().await;
    });
}

/// A server may answer a client-streaming call before the request ends.
/// The call returns that answer at once, and stops sending: the request
/// stream, which would never end, is dropped.
#[test]
fn client_streaming_returns_an_answer_sent_before_the_request_ends() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let dropped = Rc::new(Cell::new(false));
        let guard = Guard(dropped.clone());
        let rest = futures_util::stream::pending::<Num>().map(move |n| {
            let _guard = &guard;
            n
        });
        let input = futures_util::stream::once(async { num(7) }).chain(rest);
        let call = c.client_streaming(Request::new(input), "/test.Svc/FirstOf", Codec::default());
        let resp = rt::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call returns the server's answer")
            .unwrap();
        assert_eq!(resp.into_inner().value, 7);
        assert!(dropped.get(), "the request stream is dropped");
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_with_trailing_error() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(4)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        let got: Vec<i64> = resp.into_inner().map(|n| n.unwrap().value).collect().await;
        assert_eq!(got, [0, 1, 2, 3]);
        let resp = c
            .server_streaming(Request::new(num(-2)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        assert_eq!(s.message().await.unwrap().unwrap().value, 1);
        assert_eq!(s.message().await.unwrap_err().code(), Code::Aborted);
        server.shutdown().await;
    });
}

#[test]
fn bidirectional_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let input = futures_util::stream::iter((1..=50).map(num));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let mut got = Vec::new();
        while let Some(n) = s.message().await.unwrap() {
            got.push(n.value);
        }
        assert_eq!(got, (1..=50).map(|i| i * 2).collect::<Vec<_>>());
        server.shutdown().await;
    });
}

#[test]
fn every_call_kind_names_the_server() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let unary = c
            .unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(unary.remote_addr(), Some(server.addr));
        #[cfg(feature = "tls")]
        assert!(
            unary.peer_certs().is_none(),
            "plaintext has no certificates"
        );
        let input = futures_util::stream::iter((1..=3).map(num));
        let sum = c
            .client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(sum.remote_addr(), Some(server.addr));
        let count = c
            .server_streaming(Request::new(num(2)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        assert_eq!(count.remote_addr(), Some(server.addr));
        let input = futures_util::stream::iter((1..=3).map(num));
        let double = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        assert_eq!(double.remote_addr(), Some(server.addr));
        // A wrapper around the channel sees it on the call itself.
        let stream = GrpcService::call(
            &client_channel(server.addr),
            "/test.Svc/Echo",
            Request::new(()),
            usize::MAX,
        )
        .await
        .unwrap();
        assert_eq!(stream.remote_addr(), Some(server.addr));
        drop((count, double, stream));
        // A response made by hand has none.
        assert_eq!(Response::new(()).remote_addr(), None);
        server.shutdown().await;
    });
}
