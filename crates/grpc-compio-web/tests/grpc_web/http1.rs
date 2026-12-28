//! grpc-web over HTTP/1.1: unary and streaming calls, text, errors, CORS, pipelining, chunked bodies, and requests refused.

use super::*;

#[test]
fn unary_over_http1_keeps_the_connection() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        for value in [5, 6] {
            let body = web_body(value, false);
            h1.send(&web_request(
                "/test.Echo/Echo",
                "application/grpc-web+proto",
                &body,
                "",
            ))
            .await;
            let response = h1.response().await;
            assert_eq!(response.status, 200);
            assert_eq!(
                response.header("content-type"),
                Some("application/grpc-web+proto")
            );
            let web = parse_web(&response.body, false);
            assert_eq!(web.messages, [value]);
            assert_eq!(web.trailer("grpc-status"), Some("0"));
        }
        server.stop.fire();
    });
}

#[test]
fn text_and_streaming_over_http1() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(3, true);
        h1.send(&web_request(
            "/test.Echo/Count",
            "application/grpc-web-text",
            &body,
            "",
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(
            response.header("content-type"),
            Some("application/grpc-web-text")
        );
        let web = parse_web(&response.body, true);
        assert_eq!(web.messages, [0, 1, 2]);
        assert_eq!(web.trailer("grpc-status"), Some("0"));

        let body = web_body(4, false);
        h1.send(&web_request(
            "/test.Echo/Count",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let web = parse_web(&h1.response().await.body, false);
        assert_eq!(web.messages, [0, 1, 2, 3]);
        server.stop.fire();
    });
}

#[test]
fn errors_in_headers_or_in_the_trailers_frame() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(1, false);
        // Trailers-Only: the status in the headers, no body.
        h1.send(&web_request(
            "/test.Echo/Fail",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(response.status, 200);
        assert_eq!(response.header("grpc-status"), Some("5"));
        assert_eq!(response.header("grpc-message"), Some("nope"));
        assert_eq!(response.header("content-length"), Some("0"));
        assert!(response.body.is_empty());

        // After a message: the status in the trailers frame.
        h1.send(&web_request(
            "/test.Echo/FailLate",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let web = parse_web(&h1.response().await.body, false);
        assert_eq!(web.messages, [7]);
        assert_eq!(web.trailer("grpc-status"), Some("10"));
        assert_eq!(web.trailer("grpc-message"), Some("late"));

        // An unknown service.
        h1.send(&web_request(
            "/test.None/X",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        assert_eq!(h1.response().await.header("grpc-status"), Some("12"));

        // Broken base64: INTERNAL.
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web-text",
            b"!!!!",
            "",
        ))
        .await;
        assert_eq!(h1.response().await.header("grpc-status"), Some("13"));
        server.stop.fire();
    });
}

#[test]
fn cors_preflight_and_origins() {
    rt::test(|| async {
        let cors = Cors::new().allow_origins(["https://app.example"]);
        let server = start(
            Server::builder()
                .accept_http1(true)
                .http_adapter(GrpcWebLayer::new().cors(cors)),
        )
        .await;
        let mut h1 = H1::connect(server.addr).await;
        h1.send(
            b"OPTIONS /test.Echo/Echo HTTP/1.1\r\nHost: test\r\nOrigin: https://app.example\r\nAccess-Control-Request-Method: POST\r\nAccess-Control-Request-Headers: x-grpc-web, content-type\r\n\r\n",
        )
        .await;
        let response = h1.response().await;
        assert_eq!(response.status, 204);
        assert_eq!(
            response.header("access-control-allow-origin"),
            Some("https://app.example")
        );
        assert_eq!(
            response.header("access-control-allow-headers"),
            Some("x-grpc-web, content-type")
        );
        assert_eq!(response.header("access-control-max-age"), Some("86400"));

        // The call itself, from that origin, can read the status headers.
        let body = web_body(9, false);
        let extra = "Origin: https://app.example\r\n";
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            extra,
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(
            response.header("access-control-allow-origin"),
            Some("https://app.example")
        );
        assert!(
            response
                .header("access-control-expose-headers")
                .unwrap()
                .contains("grpc-status")
        );
        assert_eq!(parse_web(&response.body, false).messages, [9]);

        // Another origin is refused.
        let extra = "Origin: https://evil.example\r\n";
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            extra,
        ))
        .await;
        assert_eq!(h1.response().await.status, 403);
        server.stop.fire();
    });
}

#[test]
fn pipelined_requests_are_answered_in_order() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let mut both = web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(1, false),
            "",
        );
        both.extend(web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(2, false),
            "",
        ));
        h1.send(&both).await;
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [1]);
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [2]);
        server.stop.fire();
    });
}

#[test]
fn chunked_requests_and_connection_close() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(42, false);
        let (first, second) = body.split_at(3);
        let mut request = b"POST /test.Echo/Echo HTTP/1.1\r\nHost: test\r\nContent-Type: application/grpc-web\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_vec();
        for piece in [first, second] {
            request.extend(format!("{:x}\r\n", piece.len()).into_bytes());
            request.extend_from_slice(piece);
            request.extend_from_slice(b"\r\n");
        }
        request.extend_from_slice(b"0\r\n\r\n");
        h1.send(&request).await;
        let response = h1.response().await;
        assert_eq!(response.header("connection"), Some("close"));
        assert_eq!(parse_web(&response.body, false).messages, [42]);
        assert!(h1.closed().await, "the server closes after the response");
        server.stop.fire();
    });
}

#[test]
fn plain_grpc_and_bad_requests_over_http1_are_refused() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(1, false);
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc",
            &body,
            "",
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(response.status, 505);
        // The connection goes on.
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [1]);

        h1.send(b"POST / HTTP/1.1\r\nContent-Length: x\r\n\r\n")
            .await;
        let response = h1.response().await;
        assert_eq!(response.status, 400);
        assert!(h1.closed().await);
        server.stop.fire();
    });
}

/// Over HTTP/1.1 the handler's `Request` carries the `Host` header as its
/// authority.
#[test]
fn the_request_carries_the_host_as_its_authority() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(1, false);
        h1.send(&web_request(
            "/test.Echo/Authority",
            "application/grpc-web+proto",
            &body,
            "",
        ))
        .await;
        let response = h1.response().await;
        assert_eq!(response.status, 200);
        assert_eq!(response.header("x-authority"), Some("test"));
        let web = parse_web(&response.body, false);
        assert_eq!(web.trailer("grpc-status"), Some("0"));
        server.stop.fire();
    });
}
