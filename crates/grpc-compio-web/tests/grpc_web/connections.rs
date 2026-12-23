//! Connection and call lifecycles: timeouts, clients gone mid-body, filters, shutdowns mid-call, unread bodies, slow readers, the head limit, and big messages.

use super::*;

#[test]
fn an_idle_connection_times_out() {
    rt::test(|| async {
        let server = start(
            Server::builder()
                .accept_http1(true)
                .handshake_timeout(Duration::from_millis(200))
                .http_adapter(GrpcWebLayer::new()),
        )
        .await;
        let mut h1 = H1::connect(server.addr).await;
        // Its first bytes tell HTTP/1.1; then nothing more comes.
        h1.send(b"G").await;
        let closed = rt::timeout(Duration::from_secs(5), h1.closed()).await;
        assert_eq!(closed.ok(), Some(true));
        server.stop.fire();
    });
}

#[test]
fn a_client_gone_mid_body_ends_the_call() {
    rt::test(|| async {
        let server = start_web().await;
        let ended = ENDED.with(std::cell::Cell::get);
        let mut h1 = H1::connect(server.addr).await;
        let mut request = web_head("/test.Echo/Watched", 100, "");
        request.extend_from_slice(b"\x00\x00");
        h1.send(&request).await;
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(ENDED.with(std::cell::Cell::get), ended, "the call runs");
        drop(h1);
        // The call ends at once, though it would hold a minute.
        let start = rt::now();
        while ENDED.with(std::cell::Cell::get) == ended {
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "the call never ended"
            );
            rt::sleep(Duration::from_millis(10)).await;
        }
        // The server is still well.
        let mut h1 = H1::connect(server.addr).await;
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(3, false),
            "",
        ))
        .await;
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [3]);
        server.stop.fire();
    });
}

/// Refuses every call to `/test.Echo/Denied`.
struct DenyOne;

impl grpc_compio::server::__internal::CallFilter for DenyOne {
    fn check(&self, call: &grpc_compio::server::IncomingCall<'_>) -> Result<(), Status> {
        if call.path() == "/test.Echo/Denied" {
            return Err(Status::permission_denied("denied"));
        }
        Ok(())
    }
}

#[test]
fn heads_and_filters_refuse_over_http1() {
    rt::test(|| async {
        let server = start(
            Server::builder()
                .accept_http1(true)
                .call_filter(DenyOne)
                .http_adapter(GrpcWebLayer::new()),
        )
        .await;
        let mut h1 = H1::connect(server.addr).await;
        let body = web_body(1, false);
        // A malformed grpc-timeout: refused by the head checks.
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            "Grpc-Timeout: soon\r\n",
        ))
        .await;
        let response = h1.response().await;
        let code = response.header("grpc-status").expect("a status");
        assert_ne!(code, "0");
        assert_eq!(
            response.header("content-type"),
            Some("application/grpc-web")
        );
        // A call filter.
        h1.send(&web_request(
            "/test.Echo/Denied",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        assert_eq!(h1.response().await.header("grpc-status"), Some("7"));
        server.stop.fire();
    });
}

#[test]
fn a_shutdown_mid_call_closes_after_the_response() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        h1.send(&web_request(
            "/test.Echo/Slow",
            "application/grpc-web",
            &web_body(4, false),
            "",
        ))
        .await;
        rt::sleep(Duration::from_millis(100)).await;
        server.stop.fire();
        let response = h1.response().await;
        assert_eq!(response.header("connection"), Some("close"));
        assert_eq!(parse_web(&response.body, false).messages, [4]);
        assert!(h1.closed().await);
    });
}

#[test]
fn a_body_the_call_leaves_unread_is_read_past() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        // `Fail` answers before the body arrives; the rest of the body is
        // read past and the connection goes on.
        h1.send(&web_head("/test.Echo/Fail", 10, "")).await;
        let response = h1.response().await;
        assert_eq!(response.header("grpc-status"), Some("5"));
        h1.send(&[0u8; 4]).await;
        rt::sleep(Duration::from_millis(50)).await;
        h1.send(&[0u8; 6]).await;
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &web_body(5, false),
            "",
        ))
        .await;
        assert_eq!(parse_web(&h1.response().await.body, false).messages, [5]);

        // Past the window, the server closes instead.
        let big = 3 * 1024 * 1024;
        h1.send(&web_head("/test.Echo/Fail", big, "")).await;
        assert_eq!(h1.response().await.header("grpc-status"), Some("5"));
        let chunk = vec![0u8; 64 * 1024];
        let mut sent = 0;
        while sent < big {
            let write = async {
                h1.io.write_all(&chunk).await?;
                h1.io.flush().await
            };
            if rt::timeout(Duration::from_secs(5), write)
                .await
                .map_or(true, |written| written.is_err())
            {
                break;
            }
            sent += chunk.len();
        }
        // Whether the writes went through or stopped, the server closed.
        assert!(
            rt::timeout(Duration::from_secs(5), h1.closed())
                .await
                .expect("the server closes"),
            "sent {sent}"
        );
        server.stop.fire();
    });
}

#[test]
fn a_slow_reader_holds_the_response_back() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        let n = 100_000;
        h1.send(&web_request(
            "/test.Echo/Count",
            "application/grpc-web",
            &web_body(n, false),
            "",
        ))
        .await;
        // The client reads nothing for a while: the server's writes wait.
        rt::sleep(Duration::from_millis(200)).await;
        let web = parse_web(&h1.response().await.body, false);
        assert_eq!(web.messages.len(), n as usize);
        assert_eq!(web.trailer("grpc-status"), Some("0"));

        // Far more than the sockets hold: while the client doesn't read,
        // the server stops producing, about 64 KiB queued plus hyper's
        // buffer past what the sockets took.
        let n = 4_000_000;
        let mut h1 = H1::connect(server.addr).await;
        let before = PRODUCED.with(std::cell::Cell::get);
        let produced = || PRODUCED.with(std::cell::Cell::get) - before;
        h1.send(&web_request(
            "/test.Echo/Tally",
            "application/grpc-web",
            &web_body(n, false),
            "",
        ))
        .await;
        // Filling the buffers takes a while (under a second and about
        // 320,000 messages on a dev machine; seconds under a sanitizer,
        // which slows the server, not the kernel): it has stopped once half
        // a second adds nothing. Without backpressure it would produce all
        // `n`, or still be producing at the deadline.
        let deadline = rt::now() + Duration::from_secs(30);
        let mut first = produced();
        loop {
            rt::sleep(Duration::from_millis(500)).await;
            let now = produced();
            if now == first && now > 0 {
                break;
            }
            assert!(
                rt::now() < deadline,
                "it went on producing for a client not reading: {now}"
            );
            first = now;
        }
        rt::sleep(Duration::from_millis(500)).await;
        let then = produced();
        assert!(first > 0, "the call streams");
        assert_eq!(then, first, "it went on producing for a client not reading");
        assert!(first < n as usize, "{first} of {n}");
        server.stop.fire();
    });
}

#[test]
fn reading_ahead_stops_at_the_head_limit() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        // A slow call, then more than a head's worth of the next request.
        h1.send(&web_request(
            "/test.Echo/Slow",
            "application/grpc-web",
            &web_body(6, false),
            "",
        ))
        .await;
        let mut next = b"POST /test.Echo/Echo HTTP/1.1\r\nX-Pad: ".to_vec();
        next.extend(std::iter::repeat_n(b'a', 20 * 1024));
        // The server may close before it has read all of it.
        if h1.io.write_all(&next).await.is_ok() {
            let _ = h1.io.flush().await;
        }
        let response = h1.response().await;
        assert_eq!(parse_web(&response.body, false).messages, [6]);
        // The next head is too big: 431, and the connection closes.
        assert_eq!(h1.response().await.status, 431);
        assert!(h1.closed().await);
        server.stop.fire();
    });
}

#[test]
fn a_message_bigger_than_the_window() {
    rt::test(|| async {
        let server = start_web().await;
        let mut h1 = H1::connect(server.addr).await;
        // `value: 9` and a 2 MiB field the server doesn't know (and skips),
        // to a call that reads late: more than the 1 MiB the server lets a
        // call hold unread, so reading waits for it.
        let filler = 2 * 1024 * 1024;
        let mut message = vec![0x08, 9, 0x12];
        let mut len = filler;
        while len >= 0x80 {
            message.push((len as u8 & 0x7f) | 0x80);
            len >>= 7;
        }
        message.push(len as u8);
        message.resize(message.len() + filler, 0);
        let mut body = vec![0u8];
        body.extend_from_slice(&(message.len() as u32).to_be_bytes());
        body.extend_from_slice(&message);
        h1.send(&web_request(
            "/test.Echo/Echo",
            "application/grpc-web",
            &body,
            "",
        ))
        .await;
        let web = parse_web(&h1.response().await.body, false);
        assert_eq!(web.messages, [9]);
        assert_eq!(web.trailer("grpc-status"), Some("0"));
        server.stop.fire();
    });
}
