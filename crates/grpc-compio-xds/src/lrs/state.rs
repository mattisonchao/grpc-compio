//! The LRS protocol as a sans-IO state machine: one `StreamLoadStats`
//! stream, the clusters and interval the server asks for, the reports, and
//! reconnects with backoff.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use crate::lb::ClusterStats;
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::config::endpoint::v3 as endpoint_pb;
use crate::pb::envoy::service::load_stats::v3::{LoadStatsRequest, LoadStatsResponse};

/// The client feature that lets the server ask for every cluster.
pub(crate) const SEND_ALL_CLUSTERS: &str = "envoy.lrs.supports_send_all_clusters";

/// What the driver must do, in order.
#[derive(Debug)]
pub(crate) enum Action {
    /// Drop any current stream and open a new one.
    StartStream { generation: u64 },
    /// Send on the current stream.
    Send(Box<LoadStatsRequest>),
    /// Forget the load counted so far: reporting starts now.
    ResetLoads,
}

#[derive(Debug)]
enum Phase {
    Open { generation: u64, got_response: bool },
    Backoff { until: Instant },
}

/// What the server asked for.
#[derive(Debug, Clone)]
struct Wanted {
    all: bool,
    clusters: BTreeSet<String>,
    interval: Duration,
}

pub(crate) struct LrsState {
    node: core_pb::Node,
    phase: Phase,
    generation: u64,
    wanted: Option<Wanted>,
    next_report: Option<Instant>,
    last_report: Instant,
    initial_backoff: Duration,
    backoff_next: Duration,
    actions: Vec<Action>,
}

impl LrsState {
    /// Starts reporting as `node`: opens the first stream.
    pub(crate) fn new(mut node: core_pb::Node, initial_backoff: Duration, now: Instant) -> Self {
        if !node.client_features.iter().any(|f| f == SEND_ALL_CLUSTERS) {
            node.client_features.push(SEND_ALL_CLUSTERS.to_owned());
        }
        let mut s = LrsState {
            node,
            phase: Phase::Backoff { until: now },
            generation: 0,
            wanted: None,
            next_report: None,
            last_report: now,
            initial_backoff,
            backoff_next: initial_backoff,
            actions: Vec::new(),
        };
        s.start(now);
        s
    }

    pub(crate) fn take_actions(&mut self) -> Vec<Action> {
        std::mem::take(&mut self.actions)
    }

    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        match self.phase {
            Phase::Backoff { until } => Some(until),
            Phase::Open { .. } => self.next_report,
        }
    }

    fn start(&mut self, _now: Instant) {
        self.generation += 1;
        self.phase = Phase::Open {
            generation: self.generation,
            got_response: false,
        };
        self.wanted = None;
        self.next_report = None;
        self.actions.push(Action::StartStream {
            generation: self.generation,
        });
        self.actions.push(Action::Send(Box::new(LoadStatsRequest {
            node: Some(self.node.clone()),
            cluster_stats: Vec::new(),
        })));
    }

    /// The server said what to report and how often.
    pub(crate) fn on_response(&mut self, generation: u64, resp: LoadStatsResponse, now: Instant) {
        match &mut self.phase {
            Phase::Open {
                generation: g,
                got_response,
            } if *g == generation => *got_response = true,
            _ => return,
        }
        self.backoff_next = self.initial_backoff;
        let interval = resp
            .load_reporting_interval
            .as_ref()
            .and_then(|d| crate::resource::duration(d).ok())
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(10));
        let first = self.wanted.is_none();
        self.wanted = Some(Wanted {
            all: resp.send_all_clusters,
            clusters: resp.clusters.into_iter().collect(),
            interval,
        });
        if first {
            // Load counts from now on.
            self.actions.push(Action::ResetLoads);
            self.last_report = now;
        }
        self.next_report = Some(now + interval);
    }

    /// Runs what is due: a report (with the load `take` returns) or a
    /// reconnect.
    pub(crate) fn on_timer(&mut self, now: Instant, take: &mut dyn FnMut() -> Vec<ClusterStats>) {
        match self.phase {
            Phase::Backoff { until } if until <= now => self.start(now),
            Phase::Open { .. } => {
                let (Some(due), Some(wanted)) = (self.next_report, self.wanted.clone()) else {
                    return;
                };
                if due > now {
                    return;
                }
                let elapsed = now - self.last_report;
                self.last_report = now;
                self.next_report = Some(now + wanted.interval);
                let stats = take()
                    .into_iter()
                    .filter(|s| wanted.all || wanted.clusters.contains(&s.cluster))
                    .map(|s| cluster_stats(s, elapsed))
                    .collect::<Vec<_>>();
                self.actions.push(Action::Send(Box::new(LoadStatsRequest {
                    node: None,
                    cluster_stats: stats,
                })));
            }
            _ => {}
        }
    }

    /// The stream ended. `random` jitters the backoff.
    pub(crate) fn on_stream_closed(&mut self, generation: u64, now: Instant, random: u64) {
        let got_response = match self.phase {
            Phase::Open {
                generation: g,
                got_response,
            } if g == generation => got_response,
            _ => return,
        };
        if got_response {
            self.backoff_next = self.initial_backoff;
            self.start(now);
        } else {
            let base = self.backoff_next;
            self.backoff_next = base.mul_f64(1.6).min(Duration::from_secs(120));
            let unit = (random >> 11) as f64 / (1u64 << 53) as f64;
            let delay = base.mul_f64(1.0 + 0.2 * (2.0 * unit - 1.0));
            self.phase = Phase::Backoff { until: now + delay };
            self.next_report = None;
        }
    }
}

fn cluster_stats(s: ClusterStats, elapsed: Duration) -> endpoint_pb::ClusterStats {
    let uncategorized = s.uncategorized_drops;
    let dropped_requests: Vec<_> = s
        .drops
        .into_iter()
        .map(
            |(category, dropped_count)| endpoint_pb::cluster_stats::DroppedRequests {
                category,
                dropped_count,
            },
        )
        .collect();
    let total_dropped_requests = uncategorized
        + dropped_requests
            .iter()
            .map(|d| d.dropped_count)
            .sum::<u64>();
    endpoint_pb::ClusterStats {
        cluster_name: s.cluster,
        cluster_service_name: s.eds_service_name,
        upstream_locality_stats: s
            .localities
            .into_iter()
            .map(|(name, l)| endpoint_pb::UpstreamLocalityStats {
                locality: Some(locality_of(&name)),
                total_successful_requests: l.succeeded,
                total_requests_in_progress: l.in_progress,
                total_error_requests: l.errored,
                total_issued_requests: l.issued,
                load_metric_stats: l
                    .named_metrics
                    .iter()
                    .map(|(name, m)| endpoint_pb::EndpointLoadMetricStats {
                        metric_name: name.clone(),
                        num_requests_finished_with_metric: m.requests,
                        total_metric_value: m.total,
                    })
                    .collect(),
                cpu_utilization: unnamed(&l.cpu_utilization),
                mem_utilization: unnamed(&l.mem_utilization),
                application_utilization: unnamed(&l.application_utilization),
                ..Default::default()
            })
            .collect(),
        total_dropped_requests,
        dropped_requests,
        load_report_interval: Some(prost_types::Duration {
            seconds: elapsed.as_secs() as i64,
            nanos: elapsed.subsec_nanos() as i32,
        }),
    }
}

/// A top-level ORCA metric as LRS sends it (gRFC A85); none when no call
/// reported it.
fn unnamed(m: &crate::lb::MetricStats) -> Option<endpoint_pb::UnnamedEndpointLoadMetricStats> {
    (m.requests > 0).then_some(endpoint_pb::UnnamedEndpointLoadMetricStats {
        num_requests_finished_with_metric: m.requests,
        total_metric_value: m.total,
    })
}

/// A locality back from its JSON name.
fn locality_of(name: &str) -> core_pb::Locality {
    let v: serde_json::Value = serde_json::from_str(name).unwrap_or_default();
    let s = |k: &str| v[k].as_str().unwrap_or_default().to_owned();
    core_pb::Locality {
        region: s("region"),
        zone: s("zone"),
        sub_zone: s("subZone"),
    }
}

#[cfg(test)]
mod tests {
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
}
