use std::collections::BTreeMap;

use super::*;
use crate::lb::LocalityStats;

fn node() -> core_pb::Node {
    core_pb::Node {
        id: "n".into(),
        ..Default::default()
    }
}

fn sends(s: &mut LrsState) -> Vec<LoadStatsRequest> {
    s.take_actions()
        .into_iter()
        .filter_map(|a| match a {
            Action::Send(r) => Some(*r),
            _ => None,
        })
        .collect()
}

fn stats(cluster: &str) -> ClusterStats {
    let l = LocalityStats {
        succeeded: 5,
        errored: 1,
        in_progress: 2,
        issued: 8,
        ..Default::default()
    };
    let mut s = ClusterStats {
        cluster: cluster.into(),
        eds_service_name: "svc".into(),
        drops: BTreeMap::from([("lb".to_owned(), 2)]),
        uncategorized_drops: 1,
        ..Default::default()
    };
    s.localities = BTreeMap::from([(
        crate::cluster_tree::locality_name(&crate::resource::endpoint::LocalityId {
            region: "r".into(),
            zone: "z".into(),
            sub_zone: "s".into(),
        }),
        l,
    )]);
    s
}

const SEC: Duration = Duration::from_secs(1);

#[test]
fn first_request_then_reports_on_the_interval() {
    let t0 = Instant::now();
    let mut s = LrsState::new(node(), SEC, t0);
    let a = s.take_actions();
    assert!(matches!(a[0], Action::StartStream { generation: 1 }));
    let Action::Send(first) = &a[1] else { panic!() };
    let n = first.node.as_ref().unwrap();
    assert!(n.client_features.iter().any(|f| f == SEND_ALL_CLUSTERS));
    assert_eq!(s.poll_timeout(), None);

    s.on_response(
        1,
        LoadStatsResponse {
            clusters: vec!["c1".into()],
            load_reporting_interval: Some(prost_types::Duration {
                seconds: 5,
                nanos: 0,
            }),
            ..Default::default()
        },
        t0,
    );
    assert!(matches!(s.take_actions()[..], [Action::ResetLoads]));
    assert_eq!(s.poll_timeout(), Some(t0 + 5 * SEC));
    s.on_timer(t0 + 4 * SEC, &mut || panic!("not due"));

    let mut taken = 0;
    s.on_timer(t0 + 5 * SEC, &mut || {
        taken += 1;
        vec![stats("c1"), stats("other")]
    });
    assert_eq!(taken, 1);
    let r = sends(&mut s);
    assert_eq!(r.len(), 1);
    assert!(r[0].node.is_none());
    let c = &r[0].cluster_stats;
    assert_eq!(c.len(), 1, "only the clusters asked for");
    assert_eq!(c[0].cluster_name, "c1");
    assert_eq!(c[0].cluster_service_name, "svc");
    assert_eq!(c[0].total_dropped_requests, 3);
    assert_eq!(c[0].dropped_requests[0].category, "lb");
    assert_eq!(c[0].load_report_interval.unwrap().seconds, 5);
    let l = &c[0].upstream_locality_stats[0];
    assert_eq!(l.locality.as_ref().unwrap().zone, "z");
    assert_eq!(l.locality.as_ref().unwrap().sub_zone, "s");
    assert_eq!(
        (
            l.total_successful_requests,
            l.total_error_requests,
            l.total_requests_in_progress,
            l.total_issued_requests
        ),
        (5, 1, 2, 8)
    );
    assert_eq!(s.poll_timeout(), Some(t0 + 10 * SEC));

    // send_all_clusters reports every cluster; a new response doesn't
    // reset the counts again.
    s.on_response(
        1,
        LoadStatsResponse {
            send_all_clusters: true,
            load_reporting_interval: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            ..Default::default()
        },
        t0 + 6 * SEC,
    );
    assert!(s.take_actions().is_empty());
    s.on_timer(t0 + 7 * SEC, &mut || vec![stats("c1"), stats("other")]);
    let r = sends(&mut s);
    assert_eq!(r[0].cluster_stats.len(), 2);
    assert_eq!(
        r[0].cluster_stats[0].load_report_interval.unwrap().seconds,
        2
    );
}

#[test]
fn reconnects() {
    let t0 = Instant::now();
    let mut s = LrsState::new(node(), SEC, t0);
    s.take_actions();
    // No response: back off.
    s.on_stream_closed(1, t0, 1 << 63);
    assert_eq!(s.poll_timeout(), Some(t0 + SEC));
    s.on_timer(t0 + SEC, &mut Vec::new);
    let a = s.take_actions();
    assert!(matches!(a[0], Action::StartStream { generation: 2 }));
    // After a response, reconnect at once and ask again.
    s.on_response(2, LoadStatsResponse::default(), t0 + SEC);
    s.take_actions();
    s.on_stream_closed(2, t0 + 2 * SEC, 0);
    let a = s.take_actions();
    assert!(matches!(a[0], Action::StartStream { generation: 3 }));
    let Action::Send(r) = &a[1] else { panic!() };
    assert!(r.node.is_some());
    // Stale events are ignored.
    s.on_stream_closed(2, t0, 0);
    s.on_response(1, LoadStatsResponse::default(), t0);
    assert!(s.take_actions().is_empty());
}

/// A node that already asks for every cluster's load keeps one copy of
/// the feature.
#[test]
fn the_send_all_clusters_feature_is_added_once() {
    let mut n = node();
    n.client_features.push(SEND_ALL_CLUSTERS.to_owned());
    let mut s = LrsState::new(n, SEC, Instant::now());
    let a = s.take_actions();
    let Action::Send(first) = &a[1] else { panic!() };
    let features = &first.node.as_ref().unwrap().client_features;
    assert_eq!(
        features.iter().filter(|f| *f == SEND_ALL_CLUSTERS).count(),
        1
    );
}

/// A timer before the backoff ends does nothing.
#[test]
fn nothing_happens_before_the_backoff_ends() {
    let t0 = Instant::now();
    let mut s = LrsState::new(node(), SEC, t0);
    s.take_actions();
    s.on_stream_closed(1, t0, 1 << 63);
    s.on_timer(t0 + SEC / 2, &mut Vec::new);
    assert!(s.take_actions().is_empty());
    assert_eq!(s.poll_timeout(), Some(t0 + SEC));
}
