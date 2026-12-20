//! The configuration watcher against a fake management server that serves
//! a store of resources. Runs on compio and on compio-sim.

use std::rc::Rc;

use dependencies::Answer;
use grpc_compio::rt;

use super::watcher::answer;
use super::*;
use crate::resource::ResourceType;
use crate::testing::*;

const L: ResourceType = ResourceType::Listener;
const R: ResourceType = ResourceType::RouteConfiguration;
const C: ResourceType = ResourceType::Cluster;
const E: ResourceType = ResourceType::ClusterLoadAssignment;

async fn next(w: &mut ConfigWatcher) -> Result<Rc<XdsConfig>, ConfigError> {
    rt::timeout(WAIT, w.next()).await.expect("a config in time")
}

fn addresses(config: &XdsConfig, cluster: &str) -> Vec<String> {
    match &config.clusters[cluster] {
        Ok(ClusterConfig {
            children: ClusterChildren::Endpoints(Ok(cla)),
            ..
        }) => cla.priorities[0][0]
            .endpoints
            .iter()
            .map(|e| e.addresses[0].to_string())
            .collect(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn listener_to_endpoints() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", route_config("rc", &[("/a", "c1"), ("/", "c2")]));
        store.set(C, "c1", cluster("c1"));
        store.set(C, "c2", cluster("c2"));
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        store.set(E, "c2", endpoints("c2", &["10.0.0.2:80", "10.0.0.3:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut w = ConfigWatcher::new(&client, "svc", "svc.example.com");

        let config = next(&mut w).await.unwrap();
        assert_eq!(config.listener.name, "svc");
        assert_eq!(config.route_config.name, "rc");
        assert_eq!(config.virtual_host().routes.len(), 2);
        assert_eq!(addresses(&config, "c1"), ["10.0.0.1:80"]);
        assert_eq!(addresses(&config, "c2"), ["10.0.0.2:80", "10.0.0.3:80"]);

        // An endpoint change gives a new configuration.
        store.set(E, "c1", endpoints("c1", &["10.0.0.9:80"]));
        let config = next(&mut w).await.unwrap();
        assert_eq!(addresses(&config, "c1"), ["10.0.0.9:80"]);

        // Routes now send everything to an aggregate over c2 and a new c3.
        store.set(C, "agg", aggregate_cluster("agg", &["c3", "c2"]));
        store.set(C, "c3", cluster("c3"));
        store.set(E, "c3", endpoints("c3", &["10.0.0.4:80"]));
        store.set(R, "rc", route_config("rc", &[("/", "agg")]));
        let config = loop {
            let c = next(&mut w).await.unwrap();
            if c.clusters.contains_key("agg") {
                break c;
            }
        };
        assert_eq!(
            config.clusters.keys().collect::<Vec<_>>(),
            vec!["agg", "c2", "c3"]
        );
        match &config.clusters["agg"] {
            Ok(ClusterConfig {
                children: ClusterChildren::Aggregate(leaves),
                ..
            }) => assert_eq!(leaves, &["c3", "c2"]),
            other => panic!("{other:?}"),
        }

        // A deleted cluster fails on its own; the rest stays.
        store.remove(C, "c3");
        let config = loop {
            let c = next(&mut w).await.unwrap();
            if c.clusters["c3"].is_err() {
                break c;
            }
        };
        assert!(
            config.clusters["c3"]
                .as_ref()
                .unwrap_err()
                .contains("does not exist")
        );
        match &config.clusters["agg"] {
            Ok(ClusterConfig {
                children: ClusterChildren::Aggregate(leaves),
                ..
            }) => assert_eq!(leaves, &["c2"]),
            other => panic!("{other:?}"),
        }

        // No listener: a channel-wide error.
        store.remove(L, "svc");
        let err = loop {
            if let Err(e) = next(&mut w).await {
                break e;
            }
        };
        assert!(err.to_string().contains("listener does not exist"), "{err}");

        // And back.
        store.set(L, "svc", listener("svc", "rc"));
        let config = loop {
            if let Ok(c) = next(&mut w).await {
                break c;
            }
        };
        assert_eq!(config.listener.name, "svc");

        drop((w, client));
        fake.shutdown().await;
    });
}

#[test]
fn missing_resources_complete_with_errors() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", route_config("rc", &[("/", "c1")]));
        // c1 never shows up: after the does-not-exist timer the config
        // completes with c1 failed.
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut w = ConfigWatcher::new(&client, "svc", "svc");
        let config = next(&mut w).await.unwrap();
        assert!(
            config.clusters["c1"]
                .as_ref()
                .unwrap_err()
                .contains("does not exist")
        );

        // Once it exists (with endpoints), the config is complete.
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        store.set(C, "c1", cluster("c1"));
        let config = loop {
            let c = next(&mut w).await.unwrap();
            if c.clusters["c1"].is_ok() {
                break c;
            }
        };
        assert_eq!(addresses(&config, "c1"), ["10.0.0.1:80"]);

        drop((w, client));
        fake.shutdown().await;
    });
}

#[test]
fn errors_after_data_keep_the_data() {
    use crate::client::{WatchUpdate, XdsError};
    use crate::resource::Listener;
    let err = || WatchUpdate::<Listener>::Error(XdsError(Rc::from("stream failed")));
    let mut had = false;
    // An error with no data yet is an answer: the listener is unusable.
    assert!(matches!(answer(err(), &mut had), Some(Answer::Error(e)) if e == "stream failed"));
    let l = crate::config::dependencies::tests::listener(
        "l",
        crate::resource::listener::RouteSource::Rds("r".into()),
    );
    assert!(matches!(
        answer(WatchUpdate::Resource(l), &mut had),
        Some(Answer::Data(_))
    ));
    // Once there is data, errors are ambient: the data stays in use.
    assert!(answer(err(), &mut had).is_none());
    // Deleted: errors count again.
    assert!(matches!(
        answer(WatchUpdate::<Listener>::DoesNotExist, &mut had),
        Some(Answer::DoesNotExist)
    ));
    assert!(matches!(answer(err(), &mut had), Some(Answer::Error(_))));
}

#[test]
fn clusters_subscribed_at_call_time() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", route_config("rc", &[("/", "c1")]));
        store.set(C, "c1", cluster("c1"));
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        store.set(C, "target", cluster("target"));
        store.set(E, "target", endpoints("target", &["10.0.9.1:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut w = ConfigWatcher::new(&client, "svc", "svc");
        assert!(!next(&mut w).await.unwrap().clusters.contains_key("target"));

        let dynamic = w.dynamic_clusters();
        let sub = dynamic.subscribe("target");
        let again = dynamic.subscribe("target");
        assert_eq!(sub.cluster(), "target");
        let config = loop {
            let c = next(&mut w).await.unwrap();
            if c.clusters.contains_key("target") {
                break c;
            }
        };
        assert_eq!(addresses(&config, "target"), ["10.0.9.1:80"]);

        // One of two subscriptions goes: still subscribed.
        drop(sub);
        store.set(E, "target", endpoints("target", &["10.0.9.2:80"]));
        let config = loop {
            let c = next(&mut w).await.unwrap();
            if addresses(&c, "target") == ["10.0.9.2:80"] {
                break c;
            }
        };
        assert!(config.dynamic_clusters.contains("target"));

        // The last one goes: unsubscribed.
        drop(again);
        let config = loop {
            let c = next(&mut w).await.unwrap();
            if !c.clusters.contains_key("target") {
                break c;
            }
        };
        assert!(config.dynamic_clusters.is_empty());

        drop((w, client));
        fake.shutdown().await;
    });
}

/// A configuration that arrives while nobody waits is kept for the next
/// call.
#[test]
fn a_config_waits_for_the_next_call() {
    rt::test(|| async {
        let store = Rc::new(Store::default());
        store.set(L, "svc", listener("svc", "rc"));
        store.set(R, "rc", route_config("rc", &[("/", "c1")]));
        store.set(C, "c1", cluster("c1"));
        store.set(E, "c1", endpoints("c1", &["10.0.0.1:80"]));
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut w = ConfigWatcher::new(&client, "svc", "svc");
        // Nobody polls while the configuration comes in.
        rt::sleep(std::time::Duration::from_secs(1)).await;
        let config = next(&mut w).await.unwrap();
        assert_eq!(addresses(&config, "c1"), ["10.0.0.1:80"]);

        drop((w, client));
        fake.shutdown().await;
    });
}

/// The watcher and its subscription handles print what they hold.
#[test]
fn debug_output() {
    rt::test(|| async {
        let fake = Fake::serving(Rc::new(Store::default())).await;
        let client = fake.client();
        let w = ConfigWatcher::new(&client, "svc", "svc");
        assert_eq!(format!("{w:?}"), "ConfigWatcher { .. }");
        let dynamic = w.dynamic_clusters();
        let sub = dynamic.subscribe("target");
        assert_eq!(
            format!("{sub:?}"),
            "ClusterSubscription { cluster: \"target\" }"
        );
        assert_eq!(
            format!("{dynamic:?}"),
            "DynamicClusters { clusters: {\"target\": 1} }"
        );
        drop((sub, w, client));
        fake.shutdown().await;
    });
}
