//! Call limits per connection and per slot: waiting calls, deadlines, full queues, pushback, shutdown and keepalive.

use super::*;

/// How many calls the observer saw queued.
fn queued(events: &Events) -> usize {
    let seen = events.0.borrow();
    seen.iter()
        .filter(|event| matches!(event, OverloadEvent::CallQueued { .. }))
        .count()
}

#[test]
fn calls_past_the_limit_wait_their_turn() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let events = Events::default();
        let server = Server::builder()
            .observer(events.clone())
            .concurrency_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        // A runs and B is queued, however slow the machine.
        until("A runs and B is queued", || {
            started.get() == 1 && queued(&events) == 1
        })
        .await;
        assert_eq!(started.get(), 1, "the second call waits");

        // Another connection has a limit of its own.
        let mut other = connect(server.addr).await;
        let answer = call(&mut other, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(started.get(), 2);

        let a = a.release(b"a").await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(a.messages(), [Bytes::from_static(b"a")]);
        let b = b.release(b"b").await;
        assert_eq!(b.code(), Code::Ok);
        assert_eq!(b.messages(), [Bytes::from_static(b"b")]);
        assert_eq!(started.get(), 3);
        server.shutdown().await;
    });
}

#[test]
fn a_waiting_call_ends_at_its_deadline_without_running() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder().concurrency_limit_per_connection(1);
        let server = common::start(service, server).await;
        let mut h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held_with(&h2, &[("grpc-timeout", "50m")]).await;
        let sent = rt::now();
        let b = b.answer().await;
        assert_eq!(b.code(), Code::DeadlineExceeded);
        assert!(rt::now() - sent >= 40 * MS, "{:?}", rt::now() - sent);
        assert_eq!(started.get(), 1, "its handler never ran");

        // The running call and the queue go on as before.
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        let c = call(&mut h2, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(c.code(), Code::Ok);
        assert_eq!(started.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn a_full_queue_sheds_calls_with_resource_exhausted() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(1);
        let server = common::start(service, server).await;
        let mut h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        let c = held(&h2).await.answer().await;
        assert_eq!(c.code(), Code::ResourceExhausted);
        assert!(
            c.status().message().contains("this connection"),
            "{}",
            c.status().message()
        );
        // Shed at once: Trailers-Only, and no pushback unless asked for.
        assert!(c.trailers.is_none());
        assert!(c.grpc().get("grpc-retry-pushback-ms").is_none());
        assert_eq!(started.get(), 1);

        // Recovered once the calls ahead end.
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        let d = call(&mut h2, request(&path("Echo"), &[]), framed(b"d")).await;
        assert_eq!(d.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn no_queue_sheds_every_call_past_the_limit() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(0);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await.answer().await;
        assert_eq!(b.code(), Code::ResourceExhausted);
        assert_eq!(started.get(), 1);
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn a_slot_past_its_running_calls_sheds_with_pushback_then_recovers() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let shed = LoadShed::new()
            .concurrency_limit(1)
            .retry_pushback(Duration::from_millis(100));
        let server = common::start(service, Server::builder().load_shed(shed)).await;
        let one = connect(server.addr).await;
        let mut two = connect(server.addr).await;
        let a = held(&one).await;
        rt::sleep(10 * MS).await;
        // The limit is the slot's: another connection is shed too.
        let b = call(&mut two, request(&path("Echo"), &[]), framed(b"b")).await;
        assert_eq!(b.code(), Code::ResourceExhausted);
        assert!(b.status().message().contains("server slot"));
        assert_eq!(b.grpc()["grpc-retry-pushback-ms"], "100");
        assert_eq!(started.get(), 1);

        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        let c = call(&mut two, request(&path("Echo"), &[]), framed(b"c")).await;
        assert_eq!(c.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn a_slot_past_its_waiting_calls_sheds() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .load_shed(LoadShed::new().queue_limit(1));
        let server = common::start(service, server).await;
        let one = connect(server.addr).await;
        let two = connect(server.addr).await;
        let a = held(&one).await;
        let b = held(&one).await;
        // B waits on the slot before connection two sends anything.
        rt::sleep(10 * MS).await;
        let c = held(&two).await;
        // Connection two has room in its own queue, but the slot has none.
        let d = held(&two).await.answer().await;
        assert_eq!(d.code(), Code::ResourceExhausted);
        assert!(d.status().message().contains("server slot"));
        assert_eq!(started.get(), 2);

        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        assert_eq!(c.release(b"c").await.code(), Code::Ok);
        // B left the slot's queue: there is room again.
        let e = held(&two).await;
        let f = held(&two).await;
        assert_eq!(e.release(b"e").await.code(), Code::Ok);
        assert_eq!(f.release(b"f").await.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn waiting_calls_still_run_during_a_graceful_shutdown() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        let events = Events::default();
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .observer(events.clone());
        let server = common::start(service, server).await;
        let addr = server.addr;
        let h2 = connect(addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        // A runs and B waits behind it, both on the server, before the
        // shutdown: a B that arrived after the GOAWAY would be refused
        // instead (#177).
        until("A running and B waiting", || {
            started.get() == 1
                && events
                    .0
                    .borrow()
                    .iter()
                    .any(|event| matches!(event, OverloadEvent::CallQueued { .. }))
        })
        .await;
        server.stop.fire();
        // The shutdown has begun once the listener refuses new clients.
        let give_up = rt::now() + Duration::from_secs(10);
        while rt::TcpStream::connect(addr).await.is_ok() {
            assert!(rt::now() < give_up, "the listener still accepts after 10 s");
            rt::sleep(MS).await;
        }
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        assert_eq!(started.get(), 2);
        rt::timeout(Duration::from_secs(5), server.serving)
            .await
            .expect("the server returns once both calls ended")
            .unwrap()
            .unwrap();
    });
}

#[test]
fn keepalive_keeps_a_connection_with_waiting_calls() {
    rt::test(|| async {
        let (service, started) = counted_echo();
        // PINGs every 30 ms; a second for each answer, so a client slowed
        // by a loaded machine still answers in time.
        let server = Server::builder()
            .concurrency_limit_per_connection(1)
            .http2_keepalive_interval(Duration::from_millis(30))
            .http2_keepalive_timeout(Duration::from_secs(1));
        let server = common::start(service, server).await;
        // Through a relay that records the frames, to count the PINGs.
        let (addr, frames) = crate::wire::relay(server.addr).await;
        let h2 = connect(addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        // Keep-alive rounds pass while B waits (two PINGs, however slow
        // the machine); the client answers them.
        until("two keep-alive PINGs", || {
            crate::wire::pings(&frames.borrow().from_server, false) >= 2
        })
        .await;
        assert_eq!(started.get(), 1, "B still waits");
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        server.shutdown().await;
    });
}

#[test]
fn routed_calls_count_on_the_connection_they_arrived_on() {
    rt::test(|| async {
        // Every call is routed to slot 1, so slot 0 runs none itself.
        let slots: Vec<Slot> = Slot::group(2).collect();
        let key = RouteKey::from(HashPlacement::new(2).key_on(1));
        let route = |server: Server, me: usize| {
            server
                .slot(&slots[me])
                .route_by(HashPlacement::new(2), move |_req: &RouteRequest| {
                    Route::Key(key)
                })
        };
        let (zero, started_zero) = counted_echo();
        let (one, started_one) = counted_echo();
        let events = Events::default();
        let limited = Server::builder()
            .observer(events.clone())
            .concurrency_limit_per_connection(1);
        let slot0 = common::start(zero, route(limited, 0)).await;
        let slot1 = common::start(one, route(Server::builder(), 1)).await;
        let h2 = connect(slot0.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        // A runs on slot 1 and B waits on slot 0's connection.
        until("A runs on slot 1", || started_one.get() == 1).await;
        until("B queued on slot 0", || queued(&events) == 1).await;
        assert_eq!((started_zero.get(), started_one.get()), (0, 1));
        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        assert_eq!((started_zero.get(), started_one.get()), (0, 2));
        slot0.shutdown().await;
        slot1.shutdown().await;
    });
}
