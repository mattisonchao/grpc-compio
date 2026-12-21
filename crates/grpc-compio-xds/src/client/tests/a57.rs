use super::*;

// gRFC A57, ADS stream termination: a stream that ends before any response
// is a connectivity error every watcher hears, with the reason.
#[test]
fn a_stream_failing_before_any_response_tells_every_watcher_why() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut l = client.watch::<Listener>("l1");
        let mut c = client.watch::<Cluster>("c1");
        let mut s = fake.next_stream().await;
        until_subscribed(&mut s, CDS, &["c1"]).await;
        s.fail();
        for e in [error(&mut l).await, error(&mut c).await] {
            assert!(e.contains("management server restarting"), "{e}");
        }

        // A watcher that subscribes before the server answers again hears
        // it at once, rather than wait for the does-not-exist timer.
        let mut late = client.watch::<Listener>("l2");
        let e = error(&mut late).await;
        assert!(e.contains("management server restarting"), "{e}");

        // The next stream answers: the error is over, and a new watcher
        // hears nothing of it.
        let mut s = fake.next_stream().await;
        until_subscribed(&mut s, LDS, &["l1", "l2"]).await;
        s.respond(
            LDS,
            "1",
            "a",
            vec![listener("l1", "r"), listener("l2", "r")],
        );
        resource(&mut l).await;
        resource(&mut late).await;
        let mut fresh = client.watch::<Listener>("l3");
        quiet(&mut fresh, DNE / 3).await;

        drop((l, c, late, fresh, client));
        fake.shutdown().await;
    });
}

// gRFC A57, ADS stream termination: a stream that ends after a response is
// not an error (servers end streams to rebalance, or at a maximum
// connection age). The client reconnects at once and watchers hear nothing.
#[test]
fn a_stream_ending_after_a_response_is_not_an_error() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut l = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;
        s.request().await;
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        resource(&mut l).await;
        s.request().await;
        for _ in 0..3 {
            s.fail();
            s = fake.next_stream().await;
            assert_eq!(s.request().await.version_info, "1");
            s.respond(LDS, "1", "b", vec![listener("l1", "r")]);
            s.request().await;
        }
        // An unchanged resource is not delivered again, and no error came.
        quiet(&mut l, DNE).await;

        drop((l, client));
        fake.shutdown().await;
    });
}

// gRFC A57, connectivity failure: while the management server cannot be
// reached, watchers hear why each time a stream fails, and a resource
// without data is never reported as missing. Once it is reachable, data
// flows.
#[test]
fn an_unreachable_server_is_an_error_not_a_missing_resource() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(LDS, "l1", listener("l1", "route-1"));
        let fake = Fake::serving(store).await;
        let gate = Gate::start(fake.addr(), GateMode::Refuse).await;
        let client = client_builder(gate.addr()).build();
        let mut w = client.watch::<Listener>("l1");
        let until = rt::now() + 5 * DNE;
        let mut errors = 0;
        while let Ok(update) = rt::timeout_at(until, w.next()).await {
            match update.expect("an open watch") {
                WatchUpdate::Error(e) => {
                    let why = e.message();
                    assert!(why.starts_with("xDS stream failed: "), "{why}");
                    // With the channel's reason.
                    assert!(why.contains("connection"), "{why}");
                    errors += 1;
                }
                other => panic!("expected only errors, got {other:?}"),
            }
        }
        assert!(errors >= 2, "{errors} errors");

        gate.set(GateMode::Pass);
        let l = loop {
            match update(&mut w).await {
                WatchUpdate::Resource(l) => break l,
                WatchUpdate::Error(_) => continue,
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(route_of(l), "route-1");

        drop((w, client, gate));
        fake.shutdown().await;
    });
}

// gRFC A57, resources that do not exist: the timer starts only once the
// subscription is on a stream that reached the server, not while the
// channel is still connecting.
#[test]
fn the_does_not_exist_timer_waits_for_the_connection() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let gate = Gate::start(fake.addr(), GateMode::Hold).await;
        let client = client_builder(gate.addr()).build();
        let mut missing = client.watch::<Listener>("missing");
        // Connecting for three times the timeout: nothing is reported.
        quiet(&mut missing, 3 * DNE).await;

        gate.set(GateMode::Pass);
        let opened = rt::now();
        let mut s = fake.next_stream().await;
        s.request().await;
        assert!(matches!(
            update(&mut missing).await,
            WatchUpdate::Error(e) if e.code() == Code::NotFound
        ));
        assert!(rt::now() - opened >= DNE - Duration::from_millis(50));

        drop((missing, client, gate));
        fake.shutdown().await;
    });
}

// gRFC A57, resources that do not exist: when a stream ends and a new one
// starts, the timer starts again, only for resources without data.
#[test]
fn a_new_stream_restarts_the_timer_only_for_resources_without_data() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut l1 = client.watch::<Listener>("l1");
        let mut missing = client.watch::<Listener>("missing");
        let mut s = fake.next_stream().await;
        until_subscribed(&mut s, LDS, &["l1", "missing"]).await;
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        resource(&mut l1).await;
        s.request().await;

        // Halfway through the timer, the stream ends.
        rt::sleep(DNE / 2).await;
        s.fail();
        let restarted = rt::now();
        let mut s = fake.next_stream().await;
        s.request().await;
        assert!(matches!(
            update(&mut missing).await,
            WatchUpdate::Error(e) if e.code() == Code::NotFound
        ));
        // A whole timeout from the new stream, not the rest of the old one.
        assert!(rt::now() - restarted >= DNE - Duration::from_millis(50));
        // l1 has data: no timer, no update.
        quiet(&mut l1, DNE / 3).await;

        drop((l1, missing, client));
        fake.shutdown().await;
    });
}

// gRFC A57, ADS stream termination: attempts that get no response back off
// exponentially; a response resets the backoff.
//
// The gaps are measured on the runtime's clock. Under compio-sim that is
// virtual time, so a gap is the backoff the client chose, and the test
// checks it from both sides. On compio it is the wall clock, where a gap
// also holds scheduler delay (457 ms against a 410 ms bound on a loaded
// machine, #137), so only the lower bounds hold there.
#[test]
fn reconnects_back_off_until_a_response() {
    // An upper bound or an ordering of gaps: checked on virtual time only.
    macro_rules! on_virtual_time {
        ($assert:expr) => {
            if cfg!(compio_sim) {
                $assert;
            }
        };
    }
    rt::test(|| async {
        const INITIAL: Duration = Duration::from_millis(200);
        // The base delays are 200, 320, 512 ms, each within 20%.
        let low = |d: Duration| d.mul_f64(0.8);
        let fake = Fake::start().await;
        let client = client_builder(fake.addr())
            .initial_reconnect_backoff(INITIAL)
            .build();
        let mut w = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;
        let mut gaps = Vec::new();
        for _ in 0..3 {
            s.request().await;
            s.fail();
            let failed = rt::now();
            s = fake.next_stream().await;
            gaps.push(rt::now() - failed);
        }
        assert!(gaps[0] >= low(INITIAL), "{gaps:?}");
        assert!(gaps[2] >= low(INITIAL.mul_f64(1.6 * 1.6)), "{gaps:?}");
        on_virtual_time!(assert!(gaps[2] > gaps[0], "{gaps:?}"));

        // A response resets it: a stream that then ends comes back at once
        // ...
        s.request().await;
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        let l = loop {
            match update(&mut w).await {
                WatchUpdate::Resource(l) => break l,
                WatchUpdate::Error(_) => continue,
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(l.name, "l1");
        s.request().await;
        s.fail();
        let failed = rt::now();
        let mut s = fake.next_stream().await;
        let at_once = rt::now() - failed;
        on_virtual_time!(assert!(at_once < low(INITIAL), "{at_once:?}"));
        // ... and the next one that gets no response waits the initial
        // delay again, not the grown one.
        s.request().await;
        s.fail();
        let failed = rt::now();
        let _s = fake.next_stream().await;
        let again = rt::now() - failed;
        assert!(again >= low(INITIAL), "{again:?}");
        on_virtual_time!(assert!(
            again < low(INITIAL.mul_f64(1.6 * 1.6)),
            "{again:?}"
        ));

        drop((w, client));
        fake.shutdown().await;
    });
}
