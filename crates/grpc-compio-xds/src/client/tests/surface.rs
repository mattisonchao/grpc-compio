use super::*;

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
        let _channel =
            super::xds_client::channel_for(&crate::bootstrap::ServerConfig::insecure("not a uri"));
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
