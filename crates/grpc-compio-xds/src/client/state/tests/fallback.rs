use super::*;

fn servers(n: usize) -> AdsState {
    let mut c = config(false);
    c.data_errors = vec![c.data_errors[0]; n];
    AdsState::new(c)
}

/// (server, generation) of each stream started, in order.
type Started = (
    Vec<(ServerIndex, u64)>,
    Vec<ServerIndex>,
    Vec<(ServerIndex, DiscoveryRequest)>,
    Vec<(WatcherId, Event)>,
);

fn started(s: &mut AdsState) -> Started {
    let (mut starts, mut closes, mut sends, mut events) = (vec![], vec![], vec![], vec![]);
    for a in s.take_actions() {
        match a {
            Action::StartStream { server, generation } => starts.push((server, generation)),
            Action::CloseStream { server } => closes.push(server),
            Action::Send { server, request } => sends.push((server, *request)),
            Action::Notify { watcher, event } => events.push((watcher, event)),
            Action::Connected { .. } | Action::ResourceUpdates { .. } => {}
        }
    }
    (starts, closes, sends, events)
}

#[test]
fn falls_back_when_the_primary_never_answers_and_returns_to_it() {
    let t0 = Instant::now();
    let mut s = servers(2);
    s.watch(LDS, "l1", 1, t0);
    let (starts, _, sends, _) = started(&mut s);
    assert_eq!(starts, [(0, 1)]);
    assert_eq!(sends[0].0, 0);

    // The primary fails before answering, and l1 has no data: fall back.
    s.on_stream_closed(1, "refused", t0, MID);
    let (starts, _, sends, _) = started(&mut s);
    assert_eq!(starts, [(1, 2)]);
    assert_eq!(s.active_server(), 1);
    assert_eq!(sends[0].0, 1);
    assert_eq!(sends[0].1.resource_names, ["l1"]);
    assert!(sends[0].1.node.is_some());

    // The fallback serves l1.
    s.on_response(
        2,
        response(LDS, "f1", "n1", vec![listener("l1", "from-fallback")]),
        t0,
    );
    let (_, _, sends, events) = started(&mut s);
    assert_eq!(events.len(), 1);
    assert_eq!((sends[0].0, sends[0].1.version_info.as_str()), (1, "f1"));

    // The primary is retried; new subscriptions reach both servers.
    s.on_timer(t0 + Duration::from_secs(1));
    let (starts, _, sends, _) = started(&mut s);
    assert_eq!(starts, [(0, 3)]);
    assert!(sends.iter().all(|(srv, _)| *srv == 0));
    s.watch(LDS, "l2", 2, t0 + Duration::from_secs(1));
    let (_, _, sends, _) = started(&mut s);
    let to: Vec<_> = sends.iter().map(|(srv, _)| *srv).collect();
    assert_eq!(to, [0, 1]);
    // Versions are per server: the primary never accepted any.
    assert!(
        sends
            .iter()
            .all(|(srv, r)| *srv == 1 || r.version_info.is_empty())
    );

    // The primary answers: it is used again, and the fallback closes.
    s.on_response(
        3,
        response(
            LDS,
            "p1",
            "m1",
            vec![listener("l1", "from-primary"), listener("l2", "r")],
        ),
        t0 + Duration::from_secs(1),
    );
    let (_, closes, sends, events) = started(&mut s);
    assert_eq!(s.active_server(), 0);
    assert_eq!(closes, [1]);
    assert_eq!(sends[0].0, 0);
    assert_eq!(events.len(), 2);
    // Late events from the closed fallback are ignored.
    s.on_response(2, response(LDS, "f2", "n2", vec![]), t0);
    s.on_stream_closed(2, "closed", t0, MID);
    let (starts, _, sends, events) = started(&mut s);
    assert!(starts.is_empty() && sends.is_empty() && events.is_empty());
}

/// A route configuration `name` whose one route asks for
/// `auto_host_rewrite`.
fn rewriting_routes(name: &str) -> prost_types::Any {
    use crate::pb::envoy::config::route::v3 as route_pb;
    use route_pb::route_action::{ClusterSpecifier, HostRewriteSpecifier};
    let route = route_pb::Route {
        r#match: Some(route_pb::RouteMatch {
            path_specifier: Some(route_pb::route_match::PathSpecifier::Prefix("/".into())),
            ..Default::default()
        }),
        action: Some(route_pb::route::Action::Route(route_pb::RouteAction {
            cluster_specifier: Some(ClusterSpecifier::Cluster("c".into())),
            host_rewrite_specifier: Some(HostRewriteSpecifier::AutoHostRewrite(true)),
            ..Default::default()
        })),
        ..Default::default()
    };
    any(
        "envoy.config.route.v3.RouteConfiguration",
        &route_pb::RouteConfiguration {
            name: name.into(),
            virtual_hosts: vec![route_pb::VirtualHost {
                name: "vh".into(),
                domains: vec!["*".into()],
                routes: vec![route],
                ..Default::default()
            }],
            ..Default::default()
        },
    )
}

fn rewrites(e: &Event) -> bool {
    use crate::resource::route::RouteAction;
    let Event::Resource(r) = e else {
        panic!("{e:?}")
    };
    let rc = r.downcast_ref::<RouteConfiguration>().expect("routes");
    match &rc.virtual_hosts[0].routes[0].action {
        RouteAction::Forward(f) => f.auto_host_rewrite,
        other => panic!("{other:?}"),
    }
}

#[test]
fn auto_host_rewrite_follows_the_trust_of_the_server_that_sent_it() {
    // gRFC A81: trust is per server. The primary is not trusted, the
    // fallback is.
    let t0 = Instant::now();
    let rds = ResourceType::RouteConfiguration;
    let two = || {
        let mut c = config(false);
        c.data_errors = vec![c.data_errors[0]; 2];
        c.trusted_xds_server = vec![false, true];
        AdsState::new(c)
    };
    // From the primary: dropped.
    let mut s = two();
    s.watch(rds, "r1", 1, t0);
    started(&mut s);
    s.on_response(
        1,
        response(rds, "p1", "n1", vec![rewriting_routes("r1")]),
        t0,
    );
    let (_, _, _, events) = started(&mut s);
    assert!(!rewrites(&events[0].1), "an untrusted server can't rewrite");

    // From the fallback, once the primary fails without answering: kept.
    let mut s = two();
    s.watch(rds, "r1", 1, t0);
    started(&mut s);
    s.on_stream_closed(1, "refused", t0, MID);
    started(&mut s);
    assert_eq!(s.active_server(), 1);
    s.on_response(
        2,
        response(rds, "f1", "m1", vec![rewriting_routes("r1")]),
        t0,
    );
    let (_, _, _, events) = started(&mut s);
    assert!(rewrites(&events[0].1), "the trusted server can");
}

#[test]
fn no_fallback_while_every_resource_has_data() {
    let t0 = Instant::now();
    let mut s = servers(2);
    s.watch(LDS, "l1", 1, t0);
    started(&mut s);
    s.on_response(1, response(LDS, "v1", "n1", vec![listener("l1", "r")]), t0);
    started(&mut s);
    // It answered before: reconnect to it at once.
    s.on_stream_closed(1, "reset", t0, MID);
    let (starts, ..) = started(&mut s);
    assert_eq!(starts, [(0, 2)]);
    // Now it fails before answering, but l1 is cached: stay, back off.
    s.on_stream_closed(2, "refused", t0, MID);
    let (starts, ..) = started(&mut s);
    assert!(starts.is_empty());
    assert_eq!(s.active_server(), 0);
    assert_eq!(s.poll_timeout(), Some(t0 + Duration::from_secs(1)));
}

/// gRFC A71: a resource the server NACKed has no data, so a stream that
/// then fails before answering falls back.
#[test]
fn a_nacked_resource_without_data_falls_back() {
    let t0 = Instant::now();
    let mut s = servers(2);
    s.watch(LDS, "l1", 1, t0);
    started(&mut s);
    s.on_response(1, response(LDS, "v1", "n1", vec![bad_listener("l1")]), t0);
    started(&mut s);
    // It answered: reconnect to it, which fails before answering.
    s.on_stream_closed(1, "reset", t0, MID);
    assert_eq!(started(&mut s).0, [(0, 2)]);
    s.on_stream_closed(2, "refused", t0, MID);
    assert_eq!(started(&mut s).0, [(1, 3)]);
    assert_eq!(s.active_server(), 1);
}

#[test]
fn falls_through_several_servers() {
    let t0 = Instant::now();
    let mut s = servers(3);
    s.watch(LDS, "l1", 1, t0);
    started(&mut s);
    s.on_stream_closed(1, "refused", t0, MID);
    assert_eq!(started(&mut s).0, [(1, 2)]);
    s.on_stream_closed(2, "refused", t0, MID);
    assert_eq!(started(&mut s).0, [(2, 3)]);
    assert_eq!(s.active_server(), 2);
    // The last one failing has nowhere to go: it backs off too.
    s.on_stream_closed(3, "refused", t0, MID);
    assert!(started(&mut s).0.is_empty());
    assert_eq!(s.active_server(), 2);
    // Every server retries on its own backoff.
    s.on_timer(t0 + Duration::from_secs(1));
    let starts: Vec<_> = started(&mut s).0.iter().map(|(srv, _)| *srv).collect();
    assert_eq!(starts, [0, 1, 2]);
}

#[test]
fn backoff_is_capped() {
    let mut s = AdsState::new(config(false));
    let mut d = Duration::ZERO;
    for _ in 0..30 {
        d = s.next_backoff(0, 1u64 << 63);
    }
    assert_eq!(d, Duration::from_secs(120));
}

#[test]
fn reports_server_health_resource_updates_and_cache_states() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    s.watch(LDS, "l2", 2, t0);
    s.watch(
        LDS,
        "xdstp://auth/envoy.config.listener.v3.Listener/l3",
        3,
        t0,
    );
    // The first stream: connected.
    assert_eq!(out(&mut s).connected, [(0, true)]);
    let counts = s.resource_counts();
    assert_eq!(counts[&("#old".into(), "requested", LDS)], 2);
    assert_eq!(counts[&("auth".into(), "requested", LDS)], 1);

    // A valid and an invalid resource (plus one nobody subscribed).
    s.on_response(
        1,
        response(
            LDS,
            "v1",
            "n1",
            vec![
                listener("l1", "r"),
                bad_listener("l2"),
                listener("other", "r"),
            ],
        ),
        t0,
    );
    let o = out(&mut s);
    assert_eq!(o.updates, [(LDS, 2, 1)]);
    assert!(o.connected.is_empty(), "already connected");
    let counts = s.resource_counts();
    assert_eq!(counts[&("#old".into(), "acked", LDS)], 1);
    assert_eq!(counts[&("#old".into(), "nacked", LDS)], 1);
    // An unchanged resource counts as valid again; a bad version of a
    // cached one is nacked but cached.
    s.on_response(
        1,
        response(
            LDS,
            "v2",
            "n2",
            vec![bad_listener("l1"), listener("l2", "r")],
        ),
        t0,
    );
    assert_eq!(out(&mut s).updates, [(LDS, 1, 1)]);
    let counts = s.resource_counts();
    assert_eq!(counts[&("#old".into(), "nacked_but_cached", LDS)], 1);
    assert_eq!(counts[&("#old".into(), "acked", LDS)], 1);

    // A stream that answered ends: still healthy, it reconnects.
    s.on_stream_closed(1, "reset", t0, 0);
    assert!(out(&mut s).connected.is_empty());
    // One that fails before answering: a server failure, reported once.
    s.on_stream_closed(2, "refused", t0, 0);
    assert_eq!(out(&mut s).connected, [(0, false)]);
    s.on_timer(t0 + Duration::from_secs(5));
    out(&mut s);
    s.on_stream_closed(3, "refused", t0 + Duration::from_secs(5), 0);
    assert!(out(&mut s).connected.is_empty(), "already failing");
    // The first response after that: connected again.
    s.on_timer(t0 + Duration::from_secs(10));
    out(&mut s);
    s.on_response(4, response(LDS, "v3", "n3", vec![]), t0);
    assert_eq!(out(&mut s).connected, [(0, true)]);
    // The timer: does_not_exist.
    s.unwatch(1, t0);
    s.unwatch(2, t0);
    out(&mut s);
    s.on_timer(t0 + Duration::from_secs(100));
    assert_eq!(
        s.resource_counts().into_iter().collect::<Vec<_>>(),
        [(("auth".into(), "does_not_exist", LDS), 1)]
    );
}

/// A name unsubscribed while its only server backs off goes nowhere.
#[test]
fn unsubscribing_while_backing_off_sends_nothing() {
    let t0 = Instant::now();
    let mut s = AdsState::new(config(false));
    s.watch(LDS, "l1", 1, t0);
    out(&mut s);
    s.on_stream_closed(1, "refused", t0, MID);
    out(&mut s);
    s.unwatch(1, t0);
    assert!(out(&mut s).sent.is_empty());
}

/// A retried primary that fails again while the fallback is in use
/// backs off quietly: watchers hear nothing, the fallback stays.
#[test]
fn a_retried_primary_failing_again_tells_no_watcher() {
    let t0 = Instant::now();
    let mut s = servers(2);
    s.watch(LDS, "l1", 1, t0);
    started(&mut s);
    s.on_stream_closed(1, "refused", t0, MID);
    started(&mut s);
    assert_eq!(s.active_server(), 1);
    let t1 = t0 + Duration::from_secs(1);
    s.on_timer(t1);
    assert_eq!(started(&mut s).0, [(0, 3)]);
    s.on_stream_closed(3, "refused again", t1, MID);
    let (starts, closes, _, events) = started(&mut s);
    assert!(starts.is_empty() && closes.is_empty() && events.is_empty());
    assert_eq!(s.active_server(), 1);
}

/// The primary answering again closes the fallbacks that were started,
/// not those never used.
#[test]
fn returning_to_the_primary_closes_only_started_servers() {
    let t0 = Instant::now();
    let mut s = servers(3);
    s.watch(LDS, "l1", 1, t0);
    started(&mut s);
    s.on_stream_closed(1, "refused", t0, MID);
    assert_eq!(started(&mut s).0, [(1, 2)]);
    let t1 = t0 + Duration::from_secs(1);
    s.on_timer(t1);
    assert_eq!(started(&mut s).0, [(0, 3)]);
    s.on_response(3, response(LDS, "p1", "n1", vec![listener("l1", "r")]), t1);
    let (_, closes, _, _) = started(&mut s);
    assert_eq!(closes, [1]);
    assert_eq!(s.active_server(), 0);
}
