//! Metadata limits, and draining connections.

use super::*;

/// A call to `/test.Svc/Big` with `pad` bytes of request metadata, asking
/// for `header` and `trailer` bytes back.
async fn big(c: &Client<Channel>, pad: usize, header: usize, trailer: usize) -> Result<(), Status> {
    let mut req = Request::new(num(1));
    if pad > 0 {
        req.metadata_mut()
            .insert("x-pad", "v".repeat(pad).parse().unwrap());
    }
    req.metadata_mut()
        .insert("x-header-len", header.to_string().parse().unwrap());
    req.metadata_mut()
        .insert("x-trailer-len", trailer.to_string().parse().unwrap());
    c.unary(req, "/test.Svc/Big", Codec::default())
        .await
        .map(drop)
}

#[test]
fn request_metadata_over_the_servers_limit_fails() {
    rt::test(|| async {
        let builder = Server::builder().http2_max_header_list_size(4096);
        let server = start(Svc::default(), builder).await;
        let c = server.client();
        // Once the server's SETTINGS are in, h3 refuses to send more.
        big(&c, 100, 0, 0).await.unwrap();
        let status = big(&c, 5000, 0, 0).await.unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        big(&c, 100, 0, 0).await.unwrap();
        server.shutdown().await;
    });
}

#[test]
fn the_server_refuses_some_calls_between_the_limits() {
    rt::test(|| async {
        let builder = Server::builder()
            .http2_soft_max_header_list_size(1000)
            .http2_max_header_list_size(3000);
        let server = start(Svc::default(), builder).await;
        let c = server.client();
        let mut codes = Vec::new();
        for _ in 0..64 {
            codes.push(big(&c, 1800, 0, 0).await.map_err(|s| s.code()));
        }
        let ok = codes.iter().filter(|c| c.is_ok()).count();
        let refused = codes
            .iter()
            .filter(|c| **c == Err(Code::ResourceExhausted))
            .count();
        assert_eq!(ok + refused, codes.len(), "{codes:?}");
        assert!(ok > 0 && refused > 0, "{ok} passed, {refused} refused");
        server.shutdown().await;
    });
}

#[test]
fn response_metadata_over_the_channels_limit_fails_the_call() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = Client::new(
            server
                .endpoint()
                .http2_max_header_list_size(2048)
                .connect_lazy(),
        );
        big(&c, 0, 0, 0).await.unwrap();
        for (header, trailer) in [(3000, 0), (0, 3000)] {
            let status = big(&c, 0, header, trailer).await.unwrap_err();
            assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        }
        big(&c, 0, 1000, 1000).await.unwrap();
        server.shutdown().await;
    });
}

/// How long a server takes to finish once told to stop.
async fn time_to_stop(server: Running) -> Duration {
    let started = std::time::Instant::now();
    server.shutdown().await;
    started.elapsed()
}

#[test]
fn draining_gives_a_silent_client_a_moment_then_closes() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let endpoint = server.endpoint();
        let (called, wait_called) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        // A client that makes a call, then goes silent: its thread blocks
        // until the test is done, so it never reads the GOAWAY nor closes
        // the connection.
        let client = std::thread::spawn(move || {
            rt::block_on(async move {
                let c = Client::new(endpoint.connect_lazy());
                let resp = c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default());
                assert_eq!(resp.await.unwrap().into_inner().value, 1);
                called.send(()).unwrap();
                let _ = released.recv();
            });
        });
        while wait_called.try_recv().is_err() {
            rt::sleep(Duration::from_millis(5)).await;
        }
        let took = time_to_stop(server).await;
        // The connection's last call is done, but the server leaves the
        // client a moment to close it (it may still be taking the response)
        // before closing it: not QUIC's 30 s idle timeout.
        assert!(
            took >= Duration::from_millis(900),
            "closed at once: {took:?}"
        );
        // Far from the idle timeout; a loaded machine may stretch the
        // moment itself, which ran past a 3 s bound (#174).
        assert!(took < Duration::from_secs(10), "{took:?}");
        release.send(()).unwrap();
        client.join().unwrap();
    });
}

#[test]
fn draining_ends_once_the_client_closes() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let resp = c.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default());
        assert_eq!(resp.await.unwrap().into_inner().value, 1);
        // The client closes on the GOAWAY, its calls done: the server
        // doesn't wait out the moment it would give a silent one.
        let took = time_to_stop(server).await;
        assert!(took < Duration::from_millis(800), "{took:?}");
        c.inner().close();
    });
}

/// A call open when the server stops gracefully finishes on the draining
/// connection, though the channel's next call tries (and may fail) to
/// connect again meanwhile (#146).
#[test]
fn a_reconnect_leaves_a_draining_connections_calls_running() {
    rt::test(|| async {
        let svc = Svc::default();
        let (started, gate) = (svc.started.clone(), svc.gate.clone());
        let server = start(svc, Server::builder()).await;
        let channel = server
            .endpoint()
            .connect_timeout(Duration::from_millis(300))
            .connect_lazy();
        let a = rt::spawn({
            let c = Client::new(channel.clone());
            async move {
                c.unary(Request::new(num(7)), "/test.Svc/Gate", Codec::default())
                    .await
            }
        });
        assert!(eventually(&started).await);
        server.stop.fire();
        rt::sleep(Duration::from_millis(50)).await;
        // Whether the new connection comes up or not, A's stays.
        let b = Client::new(channel);
        let next = b.unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default());
        let _ = rt::timeout(Duration::from_secs(10), next)
            .await
            .expect("B still waiting");
        gate.fire();
        let answer = rt::timeout(Duration::from_secs(10), a)
            .await
            .expect("A still waiting")
            .unwrap()
            .unwrap();
        assert_eq!(answer.into_inner().value, 7);
        server.serving.await.unwrap().unwrap();
    });
}
