//! Metadata limits: the soft and hard limits on requests, responses and trailers, on both sides.

use super::*;

// Metadata the server receives.

#[test]
fn the_server_takes_metadata_under_the_soft_limit() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        for _ in 0..16 {
            assert_eq!(raw_echo(&mut h2, 7 * 1024).await, (200, Some(Code::Ok)));
        }
        server.shutdown().await;
    });
}

#[test]
fn the_server_refuses_metadata_over_the_hard_limit() {
    rt::test(|| async {
        let svc = Svc::default();
        let server = start(svc.clone(), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        // Refused before any handler, as gRPC C++ does.
        assert_eq!(
            raw_echo(&mut h2, 20 * 1024).await,
            (200, Some(Code::ResourceExhausted))
        );
        // Past four times the limit, h2 answers itself: HTTP 431.
        assert_eq!(raw_echo(&mut h2, 80 * 1024).await, (431, None));
        assert_eq!(svc.calls.get(), 0);
        // The connection goes on.
        assert_eq!(raw_echo(&mut h2, 10).await, (200, Some(Code::Ok)));
        server.shutdown().await;
    });
}

#[test]
fn the_server_refuses_some_calls_between_the_limits() {
    rt::test(|| async {
        let svc = Svc::default();
        let builder = Server::builder()
            .http2_soft_max_header_list_size(1000)
            .http2_max_header_list_size(3000);
        let server = start(svc.clone(), builder).await;
        let mut h2 = connect(server.addr).await;
        let mut results = Vec::new();
        for _ in 0..64 {
            // About halfway between the limits.
            let (http, code) = raw_echo(&mut h2, 1800).await;
            assert_eq!(http, 200);
            results.push(match code.unwrap() {
                Code::Ok => Ok(()),
                code => Err(code),
            });
        }
        let (ok, refused) = tally(&results);
        assert!(ok > 0 && refused > 0, "{ok} passed, {refused} refused");
        // A refused call never reached its handler.
        assert_eq!(svc.calls.get(), ok);
        server.shutdown().await;
    });
}

// Metadata the channel sends.

#[test]
fn request_metadata_over_the_servers_limit_fails_before_it_goes() {
    rt::test(|| async {
        let svc = Svc::default();
        let builder = Server::builder().http2_max_header_list_size(4096);
        let server = start(svc.clone(), builder).await;
        let c = connected(endpoint(server.addr)).await;
        let status = echo(&c, 5000, 0, 0).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert!(
            status.message().starts_with("request metadata of ")
                && status
                    .message()
                    .ends_with("exceeds the peer's limit of 4096 bytes"),
            "{status:?}"
        );
        assert_eq!(svc.calls.get(), 0);
        // The connection is fine for the next call.
        echo(&c, 100, 0, 0).await.unwrap();
        assert_eq!(svc.calls.get(), 1);
        server.shutdown().await;
    });
}

#[test]
fn a_431_ends_the_call_unknown_saying_why() {
    rt::test(|| async {
        let addr = h2_server(|respond| {
            let head = http::Response::builder().status(431).body(()).unwrap();
            let _ = respond.send_response(head, true);
        })
        .await;
        let c = client(endpoint(addr));
        let status = echo(&c, 0, 0, 0).await.unwrap_err();
        // gRPC's HTTP-to-gRPC mapping has no row for 431.
        assert_eq!(status.code(), Code::Unknown);
        assert!(
            status
                .message()
                .contains("431 Request Header Fields Too Large (the request metadata is bigger than the server takes)"),
            "{status:?}"
        );
    });
}

// Metadata the server sends.

#[test]
fn response_metadata_over_the_clients_limit_fails_the_call_on_the_server() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let io = rt::TcpStream::connect(server.addr).await.unwrap();
        let (mut h2, conn) = h2::client::Builder::new()
            .max_header_list_size(2048)
            .handshake(io)
            .await
            .unwrap();
        rt::spawn(async move {
            let _ = conn.await;
        })
        .detach();
        let ask = |header: &'static str, trailer: &'static str| {
            request(
                ECHO,
                &[("x-header-len", header), ("x-trailer-len", trailer)],
            )
        };
        let body = framed_msg(&Num {
            value: 1,
            pad: Vec::new(),
        });
        // Too big a header: the call ends Trailers-Only, with why.
        let a = call(&mut h2, ask("3000", "0"), body.clone()).await;
        assert!(a.trailers.is_none());
        assert_eq!(a.code(), Code::ResourceExhausted);
        assert!(a.headers.get("x-big").is_none());
        assert!(a.status().message().starts_with("response metadata of "));
        // Too big a trailer: the message went, then the trailers say why.
        let a = call(&mut h2, ask("0", "3000"), body.clone()).await;
        assert_eq!(a.messages().len(), 1);
        assert_eq!(a.code(), Code::ResourceExhausted);
        assert!(a.grpc().get("x-big-t").is_none());
        assert!(a.status().message().starts_with("response trailers of "));
        // Within the limit, all goes out.
        let a = call(&mut h2, ask("1000", "1000"), body).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.headers.get("x-big").unwrap().len(), 1000);
        server.shutdown().await;
    });
}

#[test]
fn the_channels_limit_reaches_the_server() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(endpoint(server.addr).http2_max_header_list_size(2048));
        for (header, trailer) in [(3000, 0), (0, 3000)] {
            let status = echo(&c, 0, header, trailer).await.unwrap_err();
            assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
            assert!(
                status.message().contains("peer's limit of 2048"),
                "{status:?}"
            );
        }
        echo(&c, 0, 1000, 1000).await.unwrap();
        server.shutdown().await;
    });
}

// Metadata the channel receives.

fn big_trailer(len: usize) -> http::HeaderMap {
    let mut trailers = http::HeaderMap::new();
    trailers.insert("x-big-t", "v".repeat(len).parse().unwrap());
    trailers
}

#[test]
fn trailers_over_the_channels_hard_limit_fail_the_call() {
    rt::test(|| async {
        // An h2 server checks nothing it sends.
        let addr = h2_server(|respond| answer_with_trailers(respond, big_trailer(20 * 1024))).await;
        let c = client(endpoint(addr));
        let status = echo(&c, 0, 0, 0).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert!(
            status.message().starts_with("response trailers of ")
                && status
                    .message()
                    .ends_with("exceeds the hard limit of 16384 bytes"),
            "{status:?}"
        );
    });
}

#[test]
fn response_headers_over_the_channels_hard_limit_fail_the_call() {
    rt::test(|| async {
        let addr = h2_server(|respond| {
            let head = http::Response::builder()
                .header("content-type", "application/grpc")
                .header("x-big", "v".repeat(20 * 1024))
                .body(())
                .unwrap();
            let _ = respond.send_response(head, false);
        })
        .await;
        let c = client(endpoint(addr));
        let status = echo(&c, 0, 0, 0).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert!(
            status.message().starts_with("response metadata of ")
                && status
                    .message()
                    .ends_with("exceeds the hard limit of 16384 bytes"),
            "{status:?}"
        );
    });
}

#[test]
fn the_channel_refuses_some_responses_between_the_limits() {
    rt::test(|| async {
        let addr = h2_server(|respond| answer_with_trailers(respond, big_trailer(1900))).await;
        let c = client(
            endpoint(addr)
                .http2_soft_max_header_list_size(1000)
                .http2_max_header_list_size(3000),
        );
        let mut results = Vec::new();
        for _ in 0..64 {
            results.push(echo(&c, 0, 0, 0).await.map_err(|s| s.code()));
        }
        let (ok, refused) = tally(&results);
        assert!(ok > 0 && refused > 0, "{ok} passed, {refused} refused");
    });
}
