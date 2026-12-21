use super::*;
use crate::pb::envoy::config::listener::v3 as listener_pb;
use crate::pb::envoy::service::discovery::v3::{ResourceError, ResourceName};
use crate::resource::cluster::tests::eds_cluster;
use crate::resource::listener::tests::{hcm_rds, listener_pb};
use crate::resource::testutil::any;
use crate::resource::{Listener, RouteConfiguration};

const DNE: Duration = Duration::from_secs(15);

const MID: u64 = 1 << 63;

fn config(ignore_resource_deletion: bool) -> Config {
    Config {
        node: core_pb::Node {
            id: "node".into(),
            ..Default::default()
        },
        data_errors: vec![DataErrorPolicy {
            drop_on_deletion: !ignore_resource_deletion,
            ..DataErrorPolicy::default()
        }],
        trusted_xds_server: vec![false],
        does_not_exist_timeout: DNE,
        decode: DecodeContext::default(),
        backoff: BackoffConfig::default(),
    }
}

fn listener(name: &str, route: &str) -> prost_types::Any {
    any(
        "envoy.config.listener.v3.Listener",
        &listener_pb(name, &hcm_rds(route)),
    )
}

fn bad_listener(name: &str) -> prost_types::Any {
    any(
        "envoy.config.listener.v3.Listener",
        &listener_pb::Listener {
            name: name.into(),
            ..Default::default()
        },
    )
}

fn response(
    ty: ResourceType,
    version: &str,
    nonce: &str,
    resources: Vec<prost_types::Any>,
) -> DiscoveryResponse {
    DiscoveryResponse {
        version_info: version.into(),
        resources,
        type_url: ty.type_url().into(),
        nonce: nonce.into(),
        ..Default::default()
    }
}

/// Splits actions into (streams started, requests sent, notifications).
#[derive(Default, Debug)]
struct Out {
    starts: Vec<u64>,
    closed: Vec<ServerIndex>,
    sent: Vec<DiscoveryRequest>,
    events: Vec<(WatcherId, Event)>,
    connected: Vec<(ServerIndex, bool)>,
    updates: Vec<(ResourceType, u64, u64)>,
}

fn out(s: &mut AdsState) -> Out {
    let mut o = Out::default();
    for a in s.take_actions() {
        match a {
            Action::StartStream { generation, .. } => o.starts.push(generation),
            Action::CloseStream { server } => o.closed.push(server),
            Action::Send { request, .. } => o.sent.push(*request),
            Action::Notify { watcher, event } => o.events.push((watcher, event)),
            Action::Connected { server, connected } => o.connected.push((server, connected)),
            Action::ResourceUpdates {
                ty, valid, invalid, ..
            } => o.updates.push((ty, valid, invalid)),
        }
    }
    o
}

fn listener_of(e: &Event) -> &Listener {
    match e {
        Event::Resource(r) => r.downcast_ref::<Listener>().expect("a Listener"),
        other => panic!("{other:?}"),
    }
}

const LDS: ResourceType = ResourceType::Listener;

#[test]
fn first_watch_opens_stream_and_subscribes_with_node() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    assert_eq!(s.poll_timeout(), None);
    s.watch(LDS, "l1", 1, t0);
    let o = out(&mut s);
    assert_eq!(o.starts, vec![1]);
    assert_eq!(o.sent.len(), 1);
    let r = &o.sent[0];
    assert_eq!(r.type_url, LDS.type_url());
    assert_eq!(r.resource_names, vec!["l1"]);
    assert_eq!(r.version_info, "");
    assert_eq!(r.response_nonce, "");
    assert_eq!(r.node.as_ref().unwrap().id, "node");
    // The timer starts once the stream reaches the server.
    assert_eq!(s.poll_timeout(), None);
    s.on_stream_connected(1, t0);
    assert_eq!(s.poll_timeout(), Some(t0 + DNE));

    // A second type: the node is not sent again.
    s.watch(ResourceType::RouteConfiguration, "r1", 2, t0);
    let o = out(&mut s);
    assert!(o.starts.is_empty());
    assert_eq!(o.sent.len(), 1);
    assert!(o.sent[0].node.is_none());
    assert_eq!(
        o.sent[0].type_url,
        ResourceType::RouteConfiguration.type_url()
    );
}

#[test]
fn ack_and_cache() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    out(&mut s);
    s.on_response(
        1,
        response(
            LDS,
            "v1",
            "n1",
            vec![listener("l1", "r1"), listener("other", "x")],
        ),
        t0,
    );
    let o = out(&mut s);
    assert_eq!(o.events.len(), 1);
    assert_eq!(o.events[0].0, 1);
    assert_eq!(listener_of(&o.events[0].1).name, "l1");
    let ack = &o.sent[0];
    assert_eq!(ack.version_info, "v1");
    assert_eq!(ack.response_nonce, "n1");
    assert_eq!(ack.resource_names, vec!["l1"]);
    assert!(ack.error_detail.is_none());
    // The timer stopped.
    assert_eq!(s.poll_timeout(), None);

    // The same resource again: ACKed, but watchers hear nothing.
    s.on_response(1, response(LDS, "v2", "n2", vec![listener("l1", "r1")]), t0);
    let o = out(&mut s);
    assert!(o.events.is_empty());
    assert_eq!(o.sent[0].version_info, "v2");

    // A change is delivered.
    s.on_response(1, response(LDS, "v3", "n3", vec![listener("l1", "r2")]), t0);
    let o = out(&mut s);
    assert_eq!(o.events.len(), 1);

    // A new watcher gets the cached resource at once, with no request.
    s.watch(LDS, "l1", 2, t0);
    let o = out(&mut s);
    assert!(o.sent.is_empty());
    assert_eq!(o.events.len(), 1);
    assert_eq!(o.events[0].0, 2);
}

#[test]
fn nack_keeps_previous_version_and_cache() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    s.watch(LDS, "l2", 2, t0);
    out(&mut s);
    s.on_response(
        1,
        response(
            LDS,
            "v1",
            "n1",
            vec![listener("l1", "r"), listener("l2", "r")],
        ),
        t0,
    );
    out(&mut s);

    s.on_response(
        1,
        response(
            LDS,
            "v2",
            "n2",
            vec![bad_listener("l1"), listener("l2", "changed")],
        ),
        t0,
    );
    let o = out(&mut s);
    let nack = &o.sent[0];
    assert_eq!(nack.version_info, "v1");
    assert_eq!(nack.response_nonce, "n2");
    let detail = nack.error_detail.as_ref().unwrap();
    assert_eq!(detail.code, grpc_compio::Code::InvalidArgument as i32);
    assert!(detail.message.contains("\"l1\""), "{}", detail.message);
    assert!(
        detail.message.contains("no api_listener"),
        "{}",
        detail.message
    );
    // l1's watcher hears the error; l2's valid update is still applied.
    assert_eq!(o.events.len(), 2);
    assert!(
        matches!(&o.events[0], (1, Event::Ambient(m)) if m.message().contains("no api_listener"))
    );
    assert_eq!(o.events[1].0, 2);
    assert!(matches!(
        &listener_of(&o.events[1].1).http_connection_manager.route_config,
        crate::resource::listener::RouteSource::Rds(r) if r == "changed"
    ));

    // A later good response is ACKed with its own version.
    s.on_response(
        1,
        response(
            LDS,
            "v3",
            "n3",
            vec![listener("l1", "r"), listener("l2", "changed")],
        ),
        t0,
    );
    let o = out(&mut s);
    assert_eq!(o.sent[0].version_info, "v3");
    assert!(o.sent[0].error_detail.is_none());
    // l1 is unchanged from the cache, but its watcher heard an error:
    // the resource again clears it.
    assert!(matches!(&o.events[..], [(1, Event::Resource(_))]));
}

#[test]
fn undecodable_and_duplicate_resources_are_nacked() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    out(&mut s);
    let wrong_type = any("envoy.config.cluster.v3.Cluster", &eds_cluster("c", ""));
    s.on_response(1, response(LDS, "v1", "n1", vec![wrong_type]), t0);
    let o = out(&mut s);
    assert!(
        o.sent[0]
            .error_detail
            .as_ref()
            .unwrap()
            .message
            .contains("resource 0")
    );
    assert_eq!(o.sent[0].version_info, "");

    s.on_response(
        1,
        response(
            LDS,
            "v2",
            "n2",
            vec![listener("l1", "a"), listener("l1", "b")],
        ),
        t0,
    );
    let o = out(&mut s);
    assert!(
        o.sent[0]
            .error_detail
            .as_ref()
            .unwrap()
            .message
            .contains("appears twice")
    );

    // An unknown type URL is NACKed for that type.
    s.on_response(
        1,
        DiscoveryResponse {
            type_url: "type.googleapis.com/some.Other".into(),
            nonce: "n3".into(),
            ..Default::default()
        },
        t0,
    );
    let o = out(&mut s);
    assert_eq!(o.sent[0].type_url, "type.googleapis.com/some.Other");
    assert_eq!(o.sent[0].response_nonce, "n3");
    assert!(o.sent[0].error_detail.is_some());
}

#[test]
fn does_not_exist_timer() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "missing", 1, t0);
    s.on_stream_connected(1, t0);
    out(&mut s);
    s.on_timer(t0 + DNE - Duration::from_millis(1));
    assert!(out(&mut s).events.is_empty());
    s.on_timer(t0 + DNE);
    let o = out(&mut s);
    assert!(matches!(o.events.as_slice(), [(1, e)] if not_found(e)));
    assert_eq!(s.poll_timeout(), None);

    // A new watcher hears it at once.
    s.watch(LDS, "missing", 2, t0 + DNE);
    assert!(matches!(
        out(&mut s).events.as_slice(),
        [(2, e)] if not_found(e)
    ));

    // If it shows up later, it is delivered.
    s.on_response(
        1,
        response(LDS, "v1", "n1", vec![listener("missing", "r")]),
        t0 + DNE,
    );
    let o = out(&mut s);
    assert_eq!(o.events.len(), 2);
}

#[test]
fn response_without_the_resource_stops_no_timer_for_rds() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    let rds = ResourceType::RouteConfiguration;
    s.watch(rds, "a", 1, t0);
    s.watch(rds, "b", 2, t0);
    out(&mut s);
    let rc = |n: &str| {
        any(
            "envoy.config.route.v3.RouteConfiguration",
            &crate::pb::envoy::config::route::v3::RouteConfiguration {
                name: n.into(),
                ..Default::default()
            },
        )
    };
    s.on_response(1, response(rds, "v1", "n1", vec![rc("a")]), t0);
    let o = out(&mut s);
    assert_eq!(o.events.len(), 1);
    assert!(o.events[0].1.is_resource::<RouteConfiguration>());
    assert_eq!(s.poll_timeout(), Some(t0 + DNE));
    // RDS is not all-in-SotW: a response without "a" does not delete it.
    s.on_response(1, response(rds, "v2", "n2", vec![rc("b")]), t0);
    let o = out(&mut s);
    assert_eq!(o.events.len(), 1);
    assert_eq!(o.events[0].0, 2);
    assert_eq!(s.poll_timeout(), None);
}

fn not_found(e: &Event) -> bool {
    matches!(e, Event::Error(e) if e.code() == Code::NotFound)
}

impl Event {
    fn is_resource<T: 'static>(&self) -> bool {
        matches!(self, Event::Resource(r) if r.downcast_ref::<T>().is_some())
    }
}

#[test]
fn sotw_deletion_and_ignore_resource_deletion() {
    for ignore in [false, true] {
        let t0 = Instant::now();
        let mut s = AdsState::new(config(ignore));
        s.watch(LDS, "l1", 1, t0);
        s.watch(LDS, "l2", 2, t0);
        out(&mut s);
        s.on_response(
            1,
            response(
                LDS,
                "v1",
                "n1",
                vec![listener("l1", "r"), listener("l2", "r")],
            ),
            t0,
        );
        out(&mut s);
        s.on_response(1, response(LDS, "v2", "n2", vec![listener("l2", "r")]), t0);
        let o = out(&mut s);
        if ignore {
            // Kept, and its watcher hears why (as C++ does).
            assert!(matches!(
                o.events.as_slice(),
                [(1, Event::Ambient(e))] if e.code() == Code::NotFound
            ));
        } else {
            assert!(matches!(o.events.as_slice(), [(1, e)] if not_found(e)));
        }
        assert!(o.sent[0].error_detail.is_none());
    }
}

#[test]
fn unsubscribe() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    s.watch(LDS, "l1", 2, t0);
    s.watch(LDS, "l2", 3, t0);
    let o = out(&mut s);
    assert_eq!(o.sent.len(), 2);
    assert_eq!(o.sent[1].resource_names, vec!["l1", "l2"]);
    s.on_response(1, response(LDS, "v1", "n1", vec![listener("l1", "r")]), t0);
    out(&mut s);

    // One of two watchers leaves: nothing changes on the wire.
    s.unwatch(1, t0);
    assert!(out(&mut s).sent.is_empty());
    // The last one leaves: the name is unsubscribed, with the current
    // version and nonce.
    s.unwatch(2, t0);
    let o = out(&mut s);
    assert_eq!(o.sent[0].resource_names, vec!["l2"]);
    assert_eq!(o.sent[0].version_info, "v1");
    assert_eq!(o.sent[0].response_nonce, "n1");
    s.unwatch(3, t0);
    let o = out(&mut s);
    assert!(o.sent[0].resource_names.is_empty());
    // Unknown ids are ignored.
    s.unwatch(42, t0);
    assert!(out(&mut s).sent.is_empty());
    // Responses for unsubscribed names are ignored but ACKed.
    s.on_response(1, response(LDS, "v2", "n2", vec![listener("l1", "r")]), t0);
    let o = out(&mut s);
    assert!(o.events.is_empty());
    assert_eq!(o.sent[0].version_info, "v2");
}

mod data_errors;
mod fallback;
mod streams;
