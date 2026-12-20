//! The client against a fake management server that runs as a grpc-compio
//! server. Runs on compio and on compio-sim.

use std::rc::Rc;
use std::time::Duration;

use grpc_compio::Code;
use grpc_compio::client::ChildChannelConfig;
use grpc_compio::rt;

use super::*;
use crate::bootstrap::Bootstrap;
use crate::resource::ResourceType;
use crate::resource::XdsResource;
use crate::resource::listener::RouteSource;
use crate::resource::{Cluster, Listener};
use crate::testing::*;

async fn update<T: XdsResource>(w: &mut ResourceWatch<T>) -> WatchUpdate<T> {
    rt::timeout(WAIT, w.next())
        .await
        .expect("an update in time")
        .expect("an open watch")
}

async fn resource<T: XdsResource>(w: &mut ResourceWatch<T>) -> Rc<T> {
    match update(w).await {
        WatchUpdate::Resource(r) => r,
        other => panic!("expected a resource, got {other:?}"),
    }
}

/// Asserts that `w` gets no update for `period` (none already queued, for
/// zero).
async fn quiet<T: XdsResource + std::fmt::Debug>(w: &mut ResourceWatch<T>, period: Duration) {
    let next = rt::timeout(period.max(Duration::from_millis(1)), w.next()).await;
    if let Ok(update) = next {
        panic!("expected no update, got {update:?}");
    }
}

/// The message of the next update, which must be an error.
async fn error<T: XdsResource + std::fmt::Debug>(w: &mut ResourceWatch<T>) -> String {
    match update(w).await {
        WatchUpdate::Error(e) => e.message().to_owned(),
        other => panic!("expected an error, got {other:?}"),
    }
}

fn route_of(l: Rc<Listener>) -> String {
    match &l.http_connection_manager.route_config {
        RouteSource::Rds(r) => r.clone(),
        other => panic!("{other:?}"),
    }
}

const LDS: ResourceType = ResourceType::Listener;
const CDS: ResourceType = ResourceType::Cluster;

#[test]
fn ack_nack_and_versions() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut w = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;

        let r = s.request().await;
        assert_eq!(r.type_url, LDS.type_url());
        assert_eq!(r.resource_names, vec!["l1"]);
        assert_eq!(r.version_info, "");
        assert_eq!(r.response_nonce, "");
        let node = r.node.expect("the node in the first request");
        assert_eq!(node.id, "test-node");
        assert_eq!(node.user_agent_name, "grpc-compio");
        assert!(
            node.client_features
                .iter()
                .any(|f| f == "xds.config.resource-in-sotw")
        );
        assert!(node.metadata.unwrap().fields.contains_key("k"));

        s.respond(LDS, "1", "a", vec![listener("l1", "route-1")]);
        assert_eq!(route_of(resource(&mut w).await), "route-1");
        let ack = s.request().await;
        assert_eq!(
            (ack.version_info.as_str(), ack.response_nonce.as_str()),
            ("1", "a")
        );
        assert!(ack.error_detail.is_none());
        assert!(ack.node.is_none());

        // An invalid version is NACKed with the last good version; the
        // watcher hears an ambient error and keeps the old resource.
        s.respond(LDS, "2", "b", vec![bad_listener("l1")]);
        match update(&mut w).await {
            WatchUpdate::AmbientError(e) => assert!(e.message().contains("no api_listener"), "{e}"),
            other => panic!("{other:?}"),
        }
        let nack = s.request().await;
        assert_eq!(
            (nack.version_info.as_str(), nack.response_nonce.as_str()),
            ("1", "b")
        );
        let detail = nack.error_detail.expect("a NACK");
        assert_eq!(detail.code, Code::InvalidArgument as i32);
        assert!(detail.message.contains("l1"), "{}", detail.message);

        s.respond(LDS, "3", "c", vec![listener("l1", "route-3")]);
        assert_eq!(route_of(resource(&mut w).await), "route-3");
        let ack = s.request().await;
        assert_eq!(
            (ack.version_info.as_str(), ack.response_nonce.as_str()),
            ("3", "c")
        );
        assert!(ack.error_detail.is_none());

        drop(w);
        drop(client);
        fake.shutdown().await;
    });
}

#[test]
fn does_not_exist() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();

        // Never answered: reported after the timeout.
        let mut missing = client.watch::<Listener>("missing");
        let mut s = fake.next_stream().await;
        s.request().await;
        let started = rt::now();
        assert!(matches!(
            update(&mut missing).await,
            WatchUpdate::Error(e) if e.code() == Code::NotFound
        ));
        assert!(rt::now() - started >= DNE - Duration::from_millis(50));

        // Deleted: an LDS response without it.
        let mut l1 = client.watch::<Listener>("l1");
        assert_eq!(s.request().await.resource_names, vec!["l1", "missing"]);
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        resource(&mut l1).await;
        s.request().await;
        s.respond(LDS, "2", "b", vec![]);
        assert!(
            matches!(update(&mut l1).await, WatchUpdate::Error(e) if e.code() == Code::NotFound)
        );
        s.request().await;

        // Back again.
        s.respond(LDS, "3", "c", vec![listener("l1", "r")]);
        resource(&mut l1).await;

        drop((missing, l1, client));
        fake.shutdown().await;
    });
}

#[test]
fn reconnect_and_resubscribe() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut l = client.watch::<Listener>("l1");
        let mut c = client.watch::<Cluster>("c1");
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.type_url, LDS.type_url());
        assert_eq!(s.request().await.type_url, CDS.type_url());
        s.respond(LDS, "7", "a", vec![listener("l1", "r")]);
        resource(&mut l).await;
        s.request().await;
        s.respond(CDS, "9", "b", vec![cluster("c1")]);
        assert_eq!(resource(&mut c).await.name, "c1");
        s.request().await;

        // The stream breaks after responses: not an error, so watchers hear
        // nothing (gRFC A57). The client reconnects at once and asks for
        // everything again with the versions it has.
        s.fail();
        let mut s = fake.next_stream().await;
        quiet(&mut l, Duration::ZERO).await;
        quiet(&mut c, Duration::ZERO).await;
        let lds = s.request().await;
        assert_eq!(lds.type_url, LDS.type_url());
        assert_eq!(lds.resource_names, vec!["l1"]);
        assert_eq!(lds.version_info, "7");
        assert_eq!(lds.response_nonce, "");
        assert!(lds.node.is_some());
        let cds = s.request().await;
        assert_eq!(cds.type_url, CDS.type_url());
        assert_eq!(cds.resource_names, vec!["c1"]);
        assert_eq!(cds.version_info, "9");

        // The new stream delivers updates; an unchanged resource is not
        // delivered again.
        s.respond(LDS, "8", "c", vec![listener("l1", "r")]);
        assert_eq!(s.request().await.version_info, "8");
        s.respond(LDS, "9", "d", vec![listener("l1", "r2")]);
        assert_eq!(route_of(resource(&mut l).await), "r2");

        // Twice in a row works too.
        s.request().await;
        s.fail();
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.version_info, "9");
        quiet(&mut l, Duration::ZERO).await;

        drop((l, c, client));
        fake.shutdown().await;
    });
}

#[test]
fn multiple_watchers_and_unsubscribe() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut w1 = client.watch::<Listener>("l1");
        let mut w2 = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.resource_names, vec!["l1"]);
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        let a = resource(&mut w1).await;
        let b = resource(&mut w2).await;
        assert!(Rc::ptr_eq(&a, &b));
        s.request().await;

        // A late watcher gets the cached resource without a request.
        let mut w3 = client.watch::<Listener>("l1");
        assert!(Rc::ptr_eq(&resource(&mut w3).await, &a));

        // Dropping one of several watchers changes nothing on the wire: the
        // next request is the one for l2.
        drop(w1);
        let w4 = client.watch::<Listener>("l2");
        assert_eq!(s.request().await.resource_names, vec!["l1", "l2"]);

        // Updates still reach the remaining watchers.
        s.respond(LDS, "2", "b", vec![listener("l1", "r2")]);
        assert_eq!(route_of(resource(&mut w2).await), "r2");
        assert_eq!(route_of(resource(&mut w3).await), "r2");
        s.request().await;

        // The last watcher of l1 leaves: l1 is unsubscribed.
        drop(w2);
        drop(w3);
        let r = s.request().await;
        assert_eq!(r.resource_names, vec!["l2"]);
        assert_eq!(
            (r.version_info.as_str(), r.response_nonce.as_str()),
            ("2", "b")
        );
        drop(w4);
        assert!(s.request().await.resource_names.is_empty());

        drop(client);
        fake.shutdown().await;
    });
}

#[test]
fn authorities() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();

        let mut unknown =
            client.watch::<Listener>("xdstp://unknown/envoy.config.listener.v3.Listener/x");
        match update(&mut unknown).await {
            WatchUpdate::Error(e) => assert!(e.message().contains("not in the bootstrap"), "{e}"),
            other => panic!("{other:?}"),
        }

        // A known authority without servers of its own uses the default
        // server.
        let name = "xdstp://known/envoy.config.listener.v3.Listener/x";
        let mut w = client.watch::<Listener>(name);
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.resource_names, vec![name]);
        s.respond(LDS, "1", "a", vec![listener(name, "r")]);
        assert_eq!(resource(&mut w).await.name, name);

        drop((unknown, w, client));
        fake.shutdown().await;
    });
}

#[test]
fn falls_back_to_the_next_server() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(LDS, "l1", listener("l1", "route-1"));
        let fake = Fake::serving(store).await;
        // The primary is a port nobody listens on.
        let bootstrap = Bootstrap::from_json(&format!(
            r#"{{"xds_servers": [
                {{"server_uri": "127.0.0.1:1", "channel_creds": [{{"type": "insecure"}}]}},
                {{"server_uri": "{}", "channel_creds": [{{"type": "insecure"}}]}}
            ]}}"#,
            fake.addr
        ))
        .unwrap();
        let client = XdsClient::builder(bootstrap)
            .does_not_exist_timeout(Duration::from_secs(30))
            .initial_reconnect_backoff(Duration::from_millis(50))
            .build();
        let mut w = client.watch::<Listener>("l1");
        let l = loop {
            match update(&mut w).await {
                WatchUpdate::Resource(l) => break l,
                // The primary's failure is reported first.
                WatchUpdate::Error(_) => continue,
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(route_of(l), "route-1");
        drop((w, client));
        fake.shutdown().await;
    });
}

/// Reads requests until one subscribes exactly `names` of type `ty`.
async fn until_subscribed(s: &mut AdsStream, ty: ResourceType, names: &[&str]) {
    loop {
        let r = s.request().await;
        if r.type_url == ty.type_url() && r.resource_names == names {
            return;
        }
    }
}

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

#[test]
fn records_gauges_and_counters() {
    use std::sync::Arc;

    use grpc_compio::metrics::TestRecorder;

    rt::test(|| async {
        let fake = Fake::start().await;
        let recorder = Arc::new(TestRecorder::default());
        let client = fake
            .client_builder()
            .metrics_recorder(recorder.clone(), "xds:///svc")
            .build();
        let server = fake.addr().to_string();
        let listener_type = "envoy.config.listener.v3.Listener";
        let mut w1 = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;
        s.request().await;
        // Callback gauges (gRFC A79): read when the plugin collects.
        assert!(recorder.of("grpc.xds_client.connected").is_empty());
        recorder.collect();
        let connected = recorder.of("grpc.xds_client.connected");
        assert_eq!(connected.len(), 1);
        assert_eq!(connected[0].value, 1.0);
        assert_eq!(connected[0].labels, ["xds:///svc", server.as_str()]);
        let resources = recorder.take();
        let requested = resources
            .iter()
            .find(|r| r.name == "grpc.xds_client.resources")
            .expect("the requested resource");
        assert_eq!(
            requested.labels,
            ["xds:///svc", "#old", "requested", listener_type]
        );
        assert_eq!(requested.value, 1.0);

        // One valid resource, then one invalid: each counted, and the
        // gauge moves from requested to acked to nacked_but_cached.
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        resource(&mut w1).await;
        s.request().await;
        s.respond(LDS, "2", "b", vec![bad_listener("l1")]);
        update(&mut w1).await;
        s.request().await;
        let valid = recorder.of("grpc.xds_client.resource_updates_valid");
        assert_eq!(valid.len(), 1);
        assert_eq!(
            valid[0].labels,
            ["xds:///svc", server.as_str(), listener_type]
        );
        assert_eq!(
            recorder.sum("grpc.xds_client.resource_updates_invalid"),
            1.0
        );
        recorder.take();
        recorder.collect();
        let gauges: Vec<(String, f64)> = recorder
            .of("grpc.xds_client.resources")
            .into_iter()
            .map(|r| (r.labels[2].clone(), r.value))
            .collect();
        assert_eq!(gauges, [("nacked_but_cached".to_owned(), 1.0)]);
        recorder.take();

        // The stream fails after a response: still healthy. The next one
        // fails before any: a server failure, and disconnected.
        s.fail();
        let mut s = fake.next_stream().await;
        s.request().await;
        assert_eq!(recorder.sum("grpc.xds_client.server_failure"), 0.0);
        s.fail();
        let mut s = fake.next_stream().await;
        s.request().await;
        assert_eq!(recorder.sum("grpc.xds_client.server_failure"), 1.0);
        recorder.collect();
        let connected = recorder.of("grpc.xds_client.connected");
        assert_eq!(connected.last().expect("recorded").value, 0.0);
        // A response: connected again.
        s.respond(LDS, "3", "c", vec![listener("l1", "r3")]);
        // After the errors the failures told.
        while !matches!(update(&mut w1).await, WatchUpdate::Resource(_)) {}
        recorder.collect();
        let connected = recorder.of("grpc.xds_client.connected");
        assert_eq!(connected.last().expect("recorded").value, 1.0);

        // The client gone, its callback is too.
        drop(w1);
        drop(client);
        fake.shutdown().await;
        assert_eq!(recorder.callbacks(), 0);
    });
}

/// The client, its builder and its watches print what identifies them.
#[test]
fn debug_output() {
    use std::sync::Arc;

    use grpc_compio::metrics::TestRecorder;

    rt::test(|| async {
        let fake = Fake::start().await;
        let builder = fake
            .client_builder()
            .metrics_recorder(Arc::new(TestRecorder::default()), "xds:///svc");
        let shown = format!("{builder:?}");
        assert!(
            shown.contains("MetricsRecorder { target: \"xds:///svc\", .. }"),
            "{shown}"
        );
        let client = builder.build();
        let shown = format!("{client:?}");
        assert!(
            shown.starts_with("XdsClient { servers: [") && shown.ends_with(", .. }"),
            "{shown}"
        );
        let w = client.watch::<Listener>("l1");
        assert_eq!(format!("{w:?}"), "ResourceWatch { id: 1 }");
        drop((w, client));
        fake.shutdown().await;
    });
}

/// A client listener watched as a server listener is an error naming the
/// kind the watch wanted.
#[test]
fn a_resource_of_the_other_kind_is_an_error() {
    use crate::server::listener::ServerListener;

    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(LDS, "l1", listener("l1", "r"));
        let fake = Fake::serving(store).await;
        let client = fake.client();
        let mut w = client.watch::<ServerListener>("l1");
        assert_eq!(error(&mut w).await, "the resource is not a ServerListener");
        drop((w, client));
        fake.shutdown().await;
    });
}

/// A watch is a `Stream` of its updates.
#[test]
fn a_watch_is_a_stream() {
    use futures_core::Stream;

    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(LDS, "l1", listener("l1", "r"));
        let fake = Fake::serving(store).await;
        let client = fake.client();
        let mut w = client.watch::<Listener>("l1");
        let next = std::future::poll_fn(|cx| std::pin::Pin::new(&mut w).poll_next(cx));
        match rt::timeout(WAIT, next).await.expect("an update in time") {
            Some(WatchUpdate::Resource(l)) => assert_eq!(route_of(l), "r"),
            other => panic!("{other:?}"),
        }
        drop((w, client));
        fake.shutdown().await;
    });
}

/// A bootstrap left without servers makes every watch an error.
#[test]
fn no_server_is_an_error() {
    rt::test(|| async {
        let mut bootstrap = Bootstrap::from_json(
            r#"{"xds_servers": [{"server_uri": "x:1", "channel_creds": [{"type": "insecure"}]}]}"#,
        )
        .unwrap();
        bootstrap.servers.clear();
        let client = XdsClient::new(bootstrap);
        let mut w = client.watch::<Listener>("l1");
        assert_eq!(error(&mut w).await, "no xDS server for \"l1\"");
    });
}

/// A server URI that is no URI still gives a channel (whose calls fail).
#[test]
fn a_malformed_server_uri_still_gives_a_channel() {
    rt::test(|| async {
        let _channel = super::xds_client::channel_for(
            &crate::bootstrap::ServerConfig::insecure("not a uri"),
            None,
        );
    });
}

/// The node sent to the server carries the bootstrap's locality and its
/// metadata, every JSON kind as its protobuf `Value`.
#[test]
fn the_node_carries_locality_and_metadata() {
    use prost_types::value::Kind;

    let bootstrap = Bootstrap::from_json(
        r#"{
            "xds_servers": [{"server_uri": "x:1", "channel_creds": [{"type": "insecure"}]}],
            "node": {
                "id": "n",
                "locality": {"region": "r", "zone": "z", "sub_zone": "s"},
                "metadata": {"null": null, "bool": true, "num": 1.5, "list": ["a"], "obj": {"k": "v"}}
            }
        }"#,
    )
    .unwrap();
    let node = super::xds_client::node_pb(&bootstrap.node);
    let l = node.locality.expect("a locality");
    assert_eq!(
        (l.region.as_str(), l.zone.as_str(), l.sub_zone.as_str()),
        ("r", "z", "s")
    );
    let fields = node.metadata.expect("metadata").fields;
    let kind = |k: &str| fields[k].kind.clone().expect("a kind");
    assert_eq!(kind("null"), Kind::NullValue(0));
    assert_eq!(kind("bool"), Kind::BoolValue(true));
    assert_eq!(kind("num"), Kind::NumberValue(1.5));
    match kind("list") {
        Kind::ListValue(l) => {
            assert_eq!(l.values[0].kind, Some(Kind::StringValue("a".into())))
        }
        other => panic!("{other:?}"),
    }
    match kind("obj") {
        Kind::StructValue(s) => {
            assert_eq!(s.fields["k"].kind, Some(Kind::StringValue("v".into())))
        }
        other => panic!("{other:?}"),
    }
}

/// A watch dropped before the driver hears of it gets nothing, and the
/// other watchers carry on.
#[test]
fn a_watch_dropped_at_once_is_not_told() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(LDS, "l1", listener("l1", "r"));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut w = client.watch::<Listener>("l1");
        resource(&mut w).await;
        // Cached: the driver would answer it at once, but it is gone.
        drop(client.watch::<Listener>("l1"));
        store.set(LDS, "l1", listener("l1", "r2"));
        assert_eq!(route_of(resource(&mut w).await), "r2");
        drop((w, client));
        fake.shutdown().await;
    });
}

/// A stream the server ends cleanly after a response is reopened quietly.
#[test]
fn a_stream_the_server_ends_is_reopened() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut w = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;
        s.request().await;
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        resource(&mut w).await;
        s.end();
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.resource_names, ["l1"]);
        quiet(&mut w, Duration::ZERO).await;
        drop((w, client));
        fake.shutdown().await;
    });
}

/// Once the primary is reachable again it is used, and the fallback's
/// stream is closed (gRFC A71).
#[test]
fn returns_to_the_primary_once_it_answers() {
    rt::test(|| async {
        let primary_store = Rc::new(Store::default());
        primary_store.set(LDS, "l1", listener("l1", "from-primary"));
        let primary = Fake::serving(primary_store).await;
        let gate = Gate::start(primary.addr(), GateMode::Refuse).await;
        let fallback_store = Rc::new(Store::default());
        fallback_store.set(LDS, "l1", listener("l1", "from-fallback"));
        let fallback = Fake::serving(fallback_store).await;
        let bootstrap = Bootstrap::from_json(&format!(
            r#"{{"xds_servers": [
                {{"server_uri": "{}", "channel_creds": [{{"type": "insecure"}}]}},
                {{"server_uri": "{}", "channel_creds": [{{"type": "insecure"}}]}}
            ]}}"#,
            gate.addr(),
            fallback.addr()
        ))
        .unwrap();
        let client = XdsClient::builder(bootstrap)
            .does_not_exist_timeout(Duration::from_secs(30))
            .initial_reconnect_backoff(Duration::from_millis(50))
            .build();
        let mut w = client.watch::<Listener>("l1");
        let mut route = String::new();
        while route != "from-fallback" {
            if let WatchUpdate::Resource(l) = update(&mut w).await {
                route = route_of(l);
            }
        }
        gate.set(GateMode::Pass);
        while route != "from-primary" {
            if let WatchUpdate::Resource(l) = update(&mut w).await {
                route = route_of(l);
            }
        }
        drop((w, client, gate));
        primary.shutdown().await;
        fallback.shutdown().await;
    });
}

/// Records the method of each call it sees. `Send` and `Sync`, so it can go
/// on an endpoint.
#[derive(Clone, Default)]
struct Paths(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

struct Unseen;

impl grpc_compio::service::CallSpan for Unseen {
    fn on_end(self, _status: &grpc_compio::Status, _elapsed: Duration) {}
}

impl grpc_compio::service::CallObserver for Paths {
    type Span = Unseen;

    fn on_start(&self, call: &grpc_compio::service::CallInfo<'_>) -> Unseen {
        let mut seen = self.0.lock().expect("not poisoned");
        seen.push(call.path().to_owned());
        Unseen
    }
}

#[test]
fn the_management_server_channel_takes_the_child_channel_config() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let seen = Paths::default();
        let children = ChildChannelConfig::new().configure({
            let seen = seen.clone();
            move |e| e.observer(seen.clone())
        });
        let client = fake.client_builder().child_channel_config(children).build();
        let mut w = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;
        s.request().await;
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        resource(&mut w).await;
        assert_eq!(
            *seen.0.lock().expect("not poisoned"),
            ["/envoy.service.discovery.v3.AggregatedDiscoveryService/StreamAggregatedResources"]
        );
        // Components opening channels for the client's parent start from
        // the same settings, which carry on to their children.
        let side = client
            .child_channel_config()
            .expect("given above")
            .endpoint("http://side.example.com")
            .expect("a valid URI");
        assert!(side.child_channels().is_some());
        // Without one, nothing.
        assert!(fake.client().child_channel_config().is_none());

        drop(w);
        drop(client);
        fake.shutdown().await;
    });
}

#[test]
fn a_malformed_server_uri_fails_its_calls_instead() {
    rt::test(|| async {
        let server = crate::bootstrap::ServerConfig::insecure("not a uri");
        let children = ChildChannelConfig::new();
        for config in [None, Some(&children)] {
            let channel = channel_for(&server, config).expect("an insecure server needs no setup");
            let mut request = grpc_compio::Request::new(());
            request.set_timeout(Duration::from_secs(5));
            let err = grpc_compio::client::Grpc::new(channel.clone())
                .unary(
                    request,
                    "/test.Svc/Echo",
                    grpc_compio::codec::ProstCodec::<(), ()>::default(),
                )
                .await
                .unwrap_err();
            // Nothing answers at the placeholder address.
            assert!(
                matches!(err.code(), Code::Unavailable | Code::DeadlineExceeded),
                "{err:?}"
            );
            channel.close();
        }
    });
}
