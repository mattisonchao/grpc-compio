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
mod tests;
