//! Calls over HTTP/3: metadata, authority, path and scheme, errors, every call kind, late request ends and response headers.

use super::*;

#[test]
fn unary_with_metadata_both_ways() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let mut req = Request::new(num(7));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        let resp = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.metadata().get("x-tag").unwrap(), "abc");
        assert_eq!(
            resp.remote_addr(),
            Some(server.addr),
            "QUIC knows the server"
        );
        assert!(resp.peer_certs().is_some(), "QUIC knows its certificates");
        assert_eq!(resp.into_inner().value, 7);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn handler_reads_authority_and_path() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let resp = c
            .unary(Request::new(num(1)), "/test.Svc/Head", Codec::default())
            .await
            .unwrap();
        let authority = server.addr.to_string();
        assert_eq!(
            resp.metadata().get("x-authority").unwrap(),
            authority.as_str()
        );
        assert_eq!(resp.metadata().get("x-path").unwrap(), "/test.Svc/Head");
        assert_eq!(resp.metadata().get("x-scheme").unwrap(), "https");
        c.inner().close();
        server.shutdown().await;
    });
}

/// `Endpoint::http2_scheme` names the `:scheme` of HTTP/3 calls too.
#[test]
fn the_scheme_override_reaches_the_handler() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let endpoint = server.endpoint().http2_scheme(http::uri::Scheme::HTTP);
        let c = Client::new(endpoint.connect_lazy());
        let resp = c
            .unary(Request::new(num(1)), "/test.Svc/Head", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.metadata().get("x-scheme").unwrap(), "http");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn authority_overrides_reach_the_handler() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let head = |c: Client<Channel>, authority: Option<&'static str>| async move {
            let mut req = Request::new(num(1));
            if let Some(authority) = authority {
                req.set_authority(authority.parse().unwrap());
            }
            let resp = c.unary(req, "/test.Svc/Head", Codec::default()).await?;
            let seen = resp.metadata().get("x-authority").unwrap();
            Ok::<_, Status>(seen.to_str().unwrap().to_owned())
        };
        // The channel's default replaces the target's; QUIC still dials the
        // address and checks its certificate.
        let channel = server
            .endpoint()
            .origin("http://virtual.example".parse().unwrap())
            .connect_lazy();
        let c = Client::new(channel);
        assert_eq!(head(c.clone(), None).await.unwrap(), "virtual.example");
        // A call's own replaces both; the certificate is valid for it.
        assert_eq!(
            head(c.clone(), Some("localhost:8443")).await.unwrap(),
            "localhost:8443"
        );
        // One the certificate is not valid for fails before it is sent.
        let err = head(c.clone(), Some("other.example")).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn error_status_with_metadata() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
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
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn client_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let input = futures_util::stream::iter((1..=10).map(num));
        let resp = c
            .client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 55);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_with_trailing_error() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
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
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn bidirectional_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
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
        c.inner().close();
        server.shutdown().await;
    });
}

/// The request body's task queues the last message and the end of the
/// request while the caller waits for a response message: the queued sends
/// still go out.
#[test]
fn the_end_of_a_late_request_goes_out() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let input = futures_util::stream::once(async {
            rt::sleep(Duration::from_millis(200)).await;
            num(1)
        });
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let reply = rt::timeout(Duration::from_secs(5), s.message())
            .await
            .expect("the request's last message never went out")
            .unwrap();
        assert_eq!(reply.map(|n| n.value), Some(2));
        assert!(s.message().await.unwrap().is_none());
        c.inner().close();
        server.shutdown().await;
    });
}

/// As `the_end_of_a_late_request_goes_out`, with the response read by a
/// spawned task, which runs only when woken. Nothing else wakes the reader
/// here: the server has sent the response head and waits for the request,
/// and QUIC wakes a stream's reader only for that stream's data. So the
/// request's last message must go out on its own.
#[test]
fn a_spawned_reader_sends_the_end_of_a_late_request() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let reading = rt::spawn({
            let c = c.clone();
            async move {
                let input = futures_util::stream::once(async {
                    rt::sleep(Duration::from_millis(100)).await;
                    num(1)
                });
                let resp = c
                    .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
                    .await
                    .unwrap();
                let mut s = resp.into_inner();
                let reply = rt::timeout(Duration::from_secs(2), s.message())
                    .await
                    .expect("the request's last message never went out")
                    .unwrap();
                assert_eq!(reply.map(|n| n.value), Some(2));
                assert!(s.message().await.unwrap().is_none());
            }
        });
        reading.await.expect("the reading task panicked");
        c.inner().close();
        server.shutdown().await;
    });
}

/// A streaming response's headers go out before the first request message:
/// a client may wait for them before it sends one.
#[test]
fn response_headers_before_the_first_message() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let input = futures_util::stream::once(async {
            rt::sleep(Duration::from_secs(1)).await;
            num(1)
        });
        let resp = rt::timeout(
            Duration::from_millis(500),
            c.streaming(Request::new(input), "/test.Svc/Double", Codec::default()),
        )
        .await
        .expect("the response headers waited for a request message")
        .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 2);
        assert!(s.message().await.unwrap().is_none());
        c.inner().close();
        server.shutdown().await;
    });
}
