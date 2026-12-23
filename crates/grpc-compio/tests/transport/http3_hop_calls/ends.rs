//! How hopped HTTP/3 calls end: cancellation, deadlines, and error statuses and trailers from the owner.

use super::*;

/// A client that drops a stream mid-call ends it on the owner slot, CANCELLED
/// there. The relay on the accepting slot ends with it, while both slots
/// serve: the connection takes one call at a time, and it takes the next. The
/// accepting slot then shuts down promptly although the client keeps the
/// connection open, so no call is left counted open.
#[test]
fn http3_client_cancel_mid_stream_reaches_the_owner_and_frees_the_relay() {
    let cluster = Cluster::start(2, |server| server.max_concurrent_streams(1));
    let key = owned_by_1();
    let c = rt::block_on(async {
        let c = cluster.client(0);
        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        assert_eq!(hint(resp.metadata()), Some(1));
        let mut ticks = resp.into_inner();
        for i in 0..3 {
            let tick = ticks.message().await.unwrap().unwrap();
            assert_eq!(tick.value, i);
            assert_from(&tick.text, 1);
        }
        drop(ticks);
        assert_eq!(
            cluster.settled("/test.Shard/Ticks", 1).await,
            [(1, Code::Cancelled)]
        );

        // The connection carries on, once the relay let go of the cancelled
        // call's stream: it has room for one.
        let next = c.unary(keyed(msg(0), key), "/test.Shard/Where", Codec::default());
        let reply = rt::timeout(Duration::from_secs(5), next).await;
        let reply = reply.expect("the relay is freed by the cancel").unwrap();
        assert_from(&reply.into_inner().text, 1);
        c
    });
    // The client stays connected (and, blocked here, can't close), and the
    // owner slot serves on, for a call of its own: the accepting slot drains
    // and stops only once the relay of the cancelled call has ended.
    let release = Arc::new(AtomicBool::new(false));
    let own_call = {
        let (addr, tls) = (cluster.addrs[1], cluster.client_tls.clone());
        let release = release.clone();
        std::thread::spawn(move || {
            rt::block_on(async {
                let own = connect_to(addr, tls);
                let call = own.unary(keyed(msg(0), key), "/test.Shard/Sleep", Codec::default());
                let released = async {
                    while !release.load(Ordering::Acquire) {
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                };
                futures_util::pin_mut!(call, released);
                let first = futures_util::future::select(call, released).await;
                assert!(
                    matches!(first, futures_util::future::Either::Right(_)),
                    "the owner's own call ended before it was released"
                );
                own.inner().close();
            });
        })
    };
    while cluster.probe.sleeping.load(Ordering::SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(5));
    }
    cluster.slot_ends_within(0, Duration::from_secs(5));
    assert_eq!(cluster.probe.sleepers_dropped.load(Ordering::SeqCst), 0);
    release.store(true, Ordering::Release);
    own_call.join().unwrap();
    cluster.stop();
    drop(c);
}

/// A client that gives up on a unary call while the owner's handler waits
/// (its request sent whole, no response yet) ends the call on the owner:
/// the handler is dropped, and the call ends CANCELLED there: the server
/// sees the client's STOP_SENDING although the call is idle.
#[test]
fn http3_unary_cancel_while_the_owner_waits_reaches_the_owner() {
    let cluster = Cluster::start(2, plain);
    let key = owned_by_1();
    rt::block_on(async {
        let c = cluster.client(0);
        c.inner().ready().await.unwrap();
        let call = c.unary(keyed(msg(0), key), "/test.Shard/Sleep", Codec::default());
        assert!(rt::timeout(Duration::from_millis(200), call).await.is_err());
        assert_eq!(
            cluster.settled("/test.Shard/Sleep", 1).await,
            [(1, Code::Cancelled)]
        );
        assert_eq!(cluster.probe.sleepers_dropped.load(Ordering::SeqCst), 1);
        c.inner().close();
    });
    cluster.stop();
}

/// The client's `grpc-timeout` reaches the owner slot's handler, and a call
/// that outlives it ends DEADLINE_EXCEEDED for the client, with the owner's
/// handler dropped.
#[test]
fn http3_deadline_crosses_the_hop_and_expires_on_the_owner() {
    let cluster = Cluster::start(2, plain);
    let key = owned_by_1();
    rt::block_on(async {
        let c = cluster.client(0);
        // Connect first: the deadline is about the call across the hop.
        c.inner().ready().await.unwrap();

        let mut req = keyed(msg(0), key);
        req.set_timeout(Duration::from_secs(20));
        let reply = c
            .unary(req, "/test.Shard/Deadline", Codec::default())
            .await
            .unwrap();
        assert_from(&reply.into_inner().text, 1);
        let (slot, left) = cluster.probe.deadline.lock().unwrap().take().unwrap();
        assert_eq!(slot, 1);
        let left = left.expect("the owner's handler sees the deadline");
        assert!(
            left > Duration::from_secs(10) && left <= Duration::from_secs(20),
            "{left:?} left"
        );

        let mut req = keyed(msg(0), key);
        req.set_timeout(Duration::from_millis(100));
        let start = rt::now();
        let err = c
            .unary(req, "/test.Shard/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded, "{err:?}");
        assert!(rt::now() - start < Duration::from_secs(5));
        let ended = cluster.settled("/test.Shard/Sleep", 1).await;
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].0, 1, "ended on the owner slot");
        assert!(
            matches!(ended[0].1, Code::DeadlineExceeded | Code::Cancelled),
            "{ended:?}"
        );
        assert_eq!(cluster.probe.sleepers_dropped.load(Ordering::SeqCst), 1);
        c.inner().close();
    });
    cluster.stop();
}

/// The owner's error statuses come back through the relay intact: code,
/// a message that needs percent-encoding, details and custom trailing
/// metadata, both Trailers-Only and after messages.
#[test]
fn http3_error_statuses_and_trailers_from_the_owner_cross_the_hop_intact() {
    let cluster = Cluster::start(2, plain);
    let key = owned_by_1();
    rt::block_on(async {
        let c = cluster.client(0);
        let err = c
            .unary(keyed(msg(0), key), "/test.Shard/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(err.message(), "slot 1: 100% full \u{2014} retry");
        assert_eq!(err.details(), &[8, 0, 0xff, 7]);
        assert_trailers(err.metadata(), "fail");
        assert_eq!(err.metadata().get("x-slot").unwrap(), "1");
        assert_eq!(
            hint(err.metadata()),
            Some(1),
            "Trailers-Only names the owner"
        );

        let resp = c
            .server_streaming(
                keyed(msg(0), key),
                "/test.Shard/FailStream",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(hint(resp.metadata()), Some(1));
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 1);
        assert_eq!(s.message().await.unwrap().unwrap().value, 2);
        let err = s.message().await.unwrap_err();
        assert_eq!(err.code(), Code::Aborted);
        assert_eq!(err.message(), "stopped on 1");
        assert_eq!(err.metadata().get("x-why").unwrap(), "because");
        assert_eq!(
            err.metadata()
                .get_bin("x-why-bin")
                .unwrap()
                .to_bytes()
                .unwrap(),
            &[0xca, 0xfe][..]
        );
        assert!(
            err.metadata().get("x-tail").is_none(),
            "the response's trailers give way to the error's"
        );
        assert_eq!(
            cluster.settled("/test.Shard/FailStream", 1).await,
            [(1, Code::Aborted)]
        );
        c.inner().close();
    });
    cluster.stop();
}
