//! Binary metadata and status details, and how calls end: a closed channel, deadlines, cancellation handles, timeouts and dropped response streams.

use super::*;

#[test]
fn binary_metadata_and_status_details_cross_the_wire() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        // Bytes that aren't text, as a google.rpc.Status would be.
        let blob: Vec<u8> = (0..=255u8).rev().chain([0, 0, 10, 13]).collect();
        let mut req = Request::new(num(1));
        req.metadata_mut()
            .insert_bin("x-blob-bin", MetadataValue::from_bytes(&blob));
        let err = c
            .unary(req, "/test.Svc/Details", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert_eq!(err.message(), "see the details");
        assert_eq!(err.details(), &blob[..], "grpc-status-details-bin");
        let echoed = err.metadata().get_bin("x-blob-bin").unwrap();
        assert_eq!(echoed.to_bytes().unwrap(), &blob[..], "binary trailers");
        server.shutdown().await;
    });
}

/// Waits up to 10 s for `flag`, polling: steps of a loaded machine take
/// their time, and only a hang should fail (#174).
async fn until_set(flag: &Cell<bool>) -> bool {
    for _ in 0..1000 {
        if flag.get() {
            return true;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    flag.get()
}

#[test]
fn closing_the_channel_cancels_its_calls() {
    rt::test(|| async {
        let svc = Svc::default();
        let (dropped, started) = (svc.dropped.clone(), svc.started.clone());
        let server = start(svc, Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let c = Client::new(channel.clone());
        let call = rt::spawn(async move {
            c.unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
                .await
        });
        // Closed once the server has the call (a fixed pause could end it
        // before the handler ran, so nothing was there to drop, #174).
        assert!(until_set(&started).await, "the server never had the call");
        channel.close();
        let err = call.await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        // The server sees the call go away.
        assert!(until_set(&dropped).await, "the handler was dropped");
        // The channel dials again for the next call.
        let c = Client::new(channel.clone());
        let resp = c
            .unary(Request::new(num(5)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 5);
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded_drops_server_handler() {
    rt::test(|| async {
        // On a loaded machine the 50 ms deadline may pass before the server
        // has the call, which then has no handler to drop: a run counts
        // only when the handler started first (#174).
        for _ in 0..20 {
            let svc = Svc::default();
            let (dropped, started) = (svc.dropped.clone(), svc.started.clone());
            let server = start(svc, Server::builder()).await;
            let c = client(server.addr);
            // Connect first: the deadline is about the call.
            c.inner().ready().await.unwrap();
            let mut req = Request::new(num(0));
            req.set_timeout(Duration::from_millis(50));
            let err = c
                .unary(req, "/test.Svc/Sleep", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::DeadlineExceeded);
            if started.get() {
                assert!(
                    until_set(&dropped).await,
                    "the server handler is dropped too"
                );
                server.shutdown().await;
                return;
            }
            server.shutdown().await;
        }
        panic!("the deadline passed before the server had the call, 20 times");
    });
}

#[test]
fn cancellation_handle_cancels_the_call() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = client(server.addr);
        let mut req = Request::new(num(0));
        let handle = req.cancellation_handle();
        let canceller = rt::spawn(async move {
            rt::sleep(Duration::from_millis(50)).await;
            handle.cancel();
        });
        let start = rt::now();
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        assert!(rt::now() - start < Duration::from_secs(5));
        canceller.await.unwrap();
        for _ in 0..100 {
            if dropped.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            dropped.get(),
            "the stream is reset, so the server handler is dropped"
        );
        server.shutdown().await;
    });
}

#[test]
fn a_call_cancelled_before_it_starts_fails_at_once() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = client(server.addr);
        let mut req = Request::new(num(1));
        req.cancellation_handle().cancel();
        let err = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn endpoint_timeout_is_the_default_deadline() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .timeout(Duration::from_millis(40));
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        server.shutdown().await;
    });
}

// `Duration::MAX` means "never" for every timeout knob, on both sides: no
// `Instant + Duration` overflow panic (it once panicked on every call).
#[test]
fn duration_max_timeouts_mean_never() {
    rt::test(|| async {
        let builder = Server::builder()
            .timeout(Duration::MAX)
            .http2_keepalive_interval(Duration::MAX)
            .http2_keepalive_timeout(Duration::MAX)
            .max_connection_idle(Duration::MAX)
            .max_connection_age(Duration::MAX)
            .max_connection_age_grace(Duration::MAX)
            .handshake_timeout(Duration::MAX);
        let server = start(Svc::default(), builder).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .timeout(Duration::MAX)
            .connect_timeout(Duration::MAX)
            .idle_timeout(Duration::MAX)
            .http2_keep_alive_interval(Duration::MAX)
            .keep_alive_timeout(Duration::MAX)
            .connect_backoff(Duration::from_millis(10), 1.6, Duration::MAX);
        let c = Client::new(endpoint.connect_lazy());
        for _ in 0..2 {
            let mut req = Request::new(num(7));
            req.set_timeout(Duration::MAX);
            let resp = c
                .unary(req, "/test.Svc/Echo", Codec::default())
                .await
                .unwrap();
            assert_eq!(resp.into_inner().value, 7);
        }
        server.shutdown().await;
    });
}

#[test]
fn dropping_response_stream_cancels_the_call() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        drop(s);
        for _ in 0..100 {
            if dropped.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.get(), "dropping the response resets the call");
        server.shutdown().await;
    });
}
