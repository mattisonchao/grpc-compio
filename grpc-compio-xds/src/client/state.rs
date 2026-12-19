//! The xDS transport protocol for one management server, as a sans-IO
//! state machine: the state-of-the-world variant over one ADS stream.
//!
//! It owns the subscriptions, the cache, the version and nonce of each
//! type, the does-not-exist timers and the reconnect backoff. Its driver
//! feeds it watches, stream events and the time, and carries out the
//! [`Action`]s it returns: open a stream, send a request, tell a watcher.

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::service::discovery::v3::{DiscoveryRequest, DiscoveryResponse};
use crate::pb::google::rpc::Status as RpcStatus;
use crate::resource::{AnyResource, DecodeContext, ResourceType};

/// A watcher, as the driver names it.
pub(crate) type WatcherId = u64;

/// What a watcher is told.
#[derive(Clone, Debug)]
pub(crate) enum Event {
    /// A new or changed resource.
    Resource(AnyResource),
    /// The resource does not exist (timer, or deleted by the server).
    DoesNotExist,
    /// The server sent an invalid version of the resource, or the stream
    /// failed. A cached resource stays in use.
    Error(Rc<str>),
}

/// What the driver must do, in order.
#[derive(Debug)]
pub(crate) enum Action {
    /// Drop any current stream and open a new one with this generation.
    /// Later events for older generations are ignored.
    StartStream { generation: u64 },
    /// Send a request on the current stream.
    Send(Box<DiscoveryRequest>),
    /// Tell a watcher something.
    Notify { watcher: WatcherId, event: Event },
}

/// Settings of the state machine.
#[derive(Debug, Clone)]
pub(crate) struct Config {
    /// The node sent in the first request on each stream.
    pub(crate) node: core_pb::Node,
    /// Keep resources the server stops sending (gRFC A53).
    pub(crate) ignore_resource_deletion: bool,
    /// How long a subscribed resource may stay unanswered before it is
    /// reported as not existing.
    pub(crate) does_not_exist_timeout: Duration,
    /// What resource validation needs.
    pub(crate) decode: DecodeContext,
    /// Reconnect backoff.
    pub(crate) backoff: BackoffConfig,
}

/// Exponential reconnect backoff with jitter.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BackoffConfig {
    pub(crate) initial: Duration,
    pub(crate) multiplier: f64,
    pub(crate) jitter: f64,
    pub(crate) max: Duration,
}

impl Default for BackoffConfig {
    fn default() -> Self {
        // gRPC's connection backoff.
        BackoffConfig {
            initial: Duration::from_secs(1),
            multiplier: 1.6,
            jitter: 0.2,
            max: Duration::from_secs(120),
        }
    }
}

#[derive(Debug)]
enum StreamState {
    /// No stream, and nothing to subscribe to yet.
    Idle,
    /// A stream is open (or opening).
    Open {
        generation: u64,
        /// Whether a response arrived on it; if so a failure reconnects at
        /// once.
        got_response: bool,
    },
    /// Waiting to reconnect.
    Backoff { until: Instant },
}

#[derive(Debug, Default)]
struct Entry {
    watchers: Vec<WatcherId>,
    /// The cached resource and the bytes it came from.
    cached: Option<(AnyResource, Vec<u8>)>,
    /// The server said (or the timer decided) it does not exist.
    does_not_exist: bool,
    /// When it is reported as not existing, if still unanswered.
    dne_deadline: Option<Instant>,
    /// The version of the response the cached resource came in.
    version: String,
    /// The last rejection of this resource: (details, version), cleared
    /// when a valid version arrives.
    nack: Option<(String, String)>,
}

/// The client's view of one subscribed resource, for CSDS.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ResourceDump {
    /// Its type.
    pub resource_type: ResourceType,
    /// Its name.
    pub name: String,
    /// The version it was accepted in; empty if never.
    pub version: String,
    /// Where it stands.
    pub status: ResourceStatus,
    /// The accepted resource as serialized on the wire, if any.
    pub raw: Option<Vec<u8>>,
    /// The last rejection: details and the version that was rejected.
    pub nack: Option<(String, String)>,
}

/// Where a subscribed resource stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResourceStatus {
    /// Asked for, no answer yet.
    Requested,
    /// The server does not have it.
    DoesNotExist,
    /// Accepted.
    Acked,
    /// The last version was rejected.
    Nacked,
}

#[derive(Debug, Default)]
struct TypeState {
    /// The last version accepted.
    version: String,
    /// The last nonce received on the current stream.
    nonce: String,
    resources: BTreeMap<String, Entry>,
}

/// The protocol state for one server.
pub(crate) struct AdsState {
    config: Config,
    types: BTreeMap<ResourceType, TypeState>,
    watchers: HashMap<WatcherId, (ResourceType, String)>,
    stream: StreamState,
    generation: u64,
    /// Whether the node was sent on the current stream.
    node_sent: bool,
    backoff_next: Duration,
    actions: Vec<Action>,
}

impl AdsState {
    pub(crate) fn new(config: Config) -> Self {
        let backoff_next = config.backoff.initial;
        AdsState {
            config,
            types: BTreeMap::new(),
            watchers: HashMap::new(),
            stream: StreamState::Idle,
            generation: 0,
            node_sent: false,
            backoff_next,
            actions: Vec::new(),
        }
    }

    /// The actions to carry out, in order.
    pub(crate) fn take_actions(&mut self) -> Vec<Action> {
        std::mem::take(&mut self.actions)
    }

    /// The next time [`on_timer`](Self::on_timer) must run.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        match self.stream {
            StreamState::Backoff { until } => Some(until),
            StreamState::Open { .. } => self
                .types
                .values()
                .flat_map(|t| t.resources.values())
                .filter_map(|e| e.dne_deadline)
                .min(),
            StreamState::Idle => None,
        }
    }

    /// Adds a watcher for `name`. It is told at once about anything cached.
    pub(crate) fn watch(&mut self, ty: ResourceType, name: &str, id: WatcherId, now: Instant) {
        self.watchers.insert(id, (ty, name.to_owned()));
        let state = self.types.entry(ty).or_default();
        let new_name = !state.resources.contains_key(name);
        let entry = state.resources.entry(name.to_owned()).or_default();
        entry.watchers.push(id);
        if let Some((res, _)) = &entry.cached {
            self.actions.push(Action::Notify {
                watcher: id,
                event: Event::Resource(res.clone()),
            });
        } else if entry.does_not_exist {
            self.actions.push(Action::Notify {
                watcher: id,
                event: Event::DoesNotExist,
            });
        }
        if new_name {
            match self.stream {
                StreamState::Idle => self.start_stream(now),
                StreamState::Open { .. } => self.send_request(ty, now),
                // The subscription goes out when the stream reopens.
                StreamState::Backoff { .. } => {}
            }
        }
    }

    /// Removes a watcher. The last watcher of a name unsubscribes it.
    pub(crate) fn unwatch(&mut self, id: WatcherId, now: Instant) {
        let Some((ty, name)) = self.watchers.remove(&id) else {
            return;
        };
        let Some(state) = self.types.get_mut(&ty) else {
            return;
        };
        let Some(entry) = state.resources.get_mut(&name) else {
            return;
        };
        entry.watchers.retain(|w| *w != id);
        if entry.watchers.is_empty() {
            state.resources.remove(&name);
            if matches!(self.stream, StreamState::Open { .. }) {
                self.send_request(ty, now);
            }
        }
    }

    /// A response arrived on the stream of `generation`.
    pub(crate) fn on_response(&mut self, generation: u64, resp: DiscoveryResponse, _now: Instant) {
        match &mut self.stream {
            StreamState::Open {
                generation: g,
                got_response,
            } if *g == generation => *got_response = true,
            _ => return,
        }
        self.backoff_next = self.config.backoff.initial;

        let Some(ty) = ResourceType::from_type_url(&resp.type_url) else {
            // A type we never asked for: NACK it as is.
            self.actions.push(Action::Send(Box::new(DiscoveryRequest {
                type_url: resp.type_url.clone(),
                response_nonce: resp.nonce,
                error_detail: Some(nack_status(&format!(
                    "unsupported resource type {:?}",
                    resp.type_url
                ))),
                ..Default::default()
            })));
            return;
        };

        let ignore_deletion = self.config.ignore_resource_deletion;
        let state = self.types.entry(ty).or_default();
        state.nonce = resp.nonce.clone();

        let mut errors = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for (i, any) in resp.resources.iter().enumerate() {
            let (name, result) = match ty.decode(any, &self.config.decode) {
                Ok(r) => r,
                Err(e) => {
                    errors.push(format!("resource {i}: {e}"));
                    continue;
                }
            };
            if !seen.insert(name.clone()) {
                errors.push(format!("resource {name:?} appears twice"));
                continue;
            }
            let Some(entry) = state.resources.get_mut(&name) else {
                // Not subscribed: ignored.
                continue;
            };
            match result {
                Ok(res) => {
                    entry.dne_deadline = None;
                    entry.does_not_exist = false;
                    entry.nack = None;
                    entry.version = resp.version_info.clone();
                    let unchanged = entry
                        .cached
                        .as_ref()
                        .is_some_and(|(_, bytes)| *bytes == any.value);
                    if !unchanged {
                        entry.cached = Some((res.clone(), any.value.clone()));
                        for w in &entry.watchers {
                            self.actions.push(Action::Notify {
                                watcher: *w,
                                event: Event::Resource(res.clone()),
                            });
                        }
                    }
                }
                Err(e) => {
                    let msg = format!("{ty} resource {name:?}: {e}");
                    // A rejected resource does not exist as far as the
                    // timer is concerned: the server did answer.
                    entry.dne_deadline = None;
                    entry.nack = Some((msg.clone(), resp.version_info.clone()));
                    let event = Event::Error(Rc::from(msg.as_str()));
                    for w in &entry.watchers {
                        self.actions.push(Action::Notify {
                            watcher: *w,
                            event: event.clone(),
                        });
                    }
                    errors.push(msg);
                }
            }
        }

        if ty.all_resources_required_in_sotw() && !ignore_deletion {
            for (name, entry) in state.resources.iter_mut() {
                if seen.contains(name) || entry.cached.is_none() {
                    continue;
                }
                entry.cached = None;
                entry.does_not_exist = true;
                for w in &entry.watchers {
                    self.actions.push(Action::Notify {
                        watcher: *w,
                        event: Event::DoesNotExist,
                    });
                }
            }
        }

        let error_detail = if errors.is_empty() {
            state.version = resp.version_info;
            None
        } else {
            Some(nack_status(&errors.join("; ")))
        };
        let names = state.resources.keys().cloned().collect();
        let version = state.version.clone();
        let nonce = state.nonce.clone();
        self.push_request(ty, names, version, nonce, error_detail);
    }

    /// Every subscribed resource and where it stands.
    pub(crate) fn dump(&self) -> Vec<ResourceDump> {
        let mut out = Vec::new();
        for (ty, state) in &self.types {
            for (name, e) in &state.resources {
                let status = if e.nack.is_some() {
                    ResourceStatus::Nacked
                } else if e.cached.is_some() {
                    ResourceStatus::Acked
                } else if e.does_not_exist {
                    ResourceStatus::DoesNotExist
                } else {
                    ResourceStatus::Requested
                };
                out.push(ResourceDump {
                    resource_type: *ty,
                    name: name.clone(),
                    version: e.version.clone(),
                    status,
                    raw: e.cached.as_ref().map(|(_, b)| b.clone()),
                    nack: e.nack.clone(),
                });
            }
        }
        out
    }

    /// The stream of `generation` ended, with `reason`. `random` (any
    /// `u64`) jitters the backoff.
    pub(crate) fn on_stream_closed(
        &mut self,
        generation: u64,
        reason: &str,
        now: Instant,
        random: u64,
    ) {
        let got_response = match self.stream {
            StreamState::Open {
                generation: g,
                got_response,
            } if g == generation => got_response,
            _ => return,
        };
        // Timers only run while a stream is up.
        let msg: Rc<str> = Rc::from(format!("xDS stream failed: {reason}").as_str());
        for state in self.types.values_mut() {
            state.nonce.clear();
            for entry in state.resources.values_mut() {
                entry.dne_deadline = None;
                for w in &entry.watchers {
                    self.actions.push(Action::Notify {
                        watcher: *w,
                        event: Event::Error(msg.clone()),
                    });
                }
            }
        }
        if got_response {
            // The server worked: try again straight away.
            self.backoff_next = self.config.backoff.initial;
            self.start_stream(now);
        } else {
            let delay = self.next_backoff(random);
            self.stream = StreamState::Backoff { until: now + delay };
        }
    }

    /// Runs what is due at `now`: reconnects and does-not-exist timers.
    pub(crate) fn on_timer(&mut self, now: Instant) {
        match self.stream {
            StreamState::Backoff { until } if until <= now => self.start_stream(now),
            StreamState::Open { .. } => {
                for state in self.types.values_mut() {
                    for entry in state.resources.values_mut() {
                        if entry.dne_deadline.is_some_and(|d| d <= now) {
                            entry.dne_deadline = None;
                            entry.does_not_exist = true;
                            for w in &entry.watchers {
                                self.actions.push(Action::Notify {
                                    watcher: *w,
                                    event: Event::DoesNotExist,
                                });
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn next_backoff(&mut self, random: u64) -> Duration {
        let b = self.config.backoff;
        let base = self.backoff_next;
        self.backoff_next = base.mul_f64(b.multiplier).min(b.max);
        // A factor in [1 - jitter, 1 + jitter].
        let unit = (random >> 11) as f64 / (1u64 << 53) as f64;
        base.mul_f64(1.0 + b.jitter * (2.0 * unit - 1.0))
    }

    fn start_stream(&mut self, now: Instant) {
        self.generation += 1;
        self.stream = StreamState::Open {
            generation: self.generation,
            got_response: false,
        };
        self.node_sent = false;
        self.actions.push(Action::StartStream {
            generation: self.generation,
        });
        let types: Vec<_> = self
            .types
            .iter()
            .filter(|(_, s)| !s.resources.is_empty())
            .map(|(t, _)| *t)
            .collect();
        for ty in types {
            self.send_request(ty, now);
        }
    }

    /// Sends the current subscription of `ty`, and starts the timers of
    /// names that have no answer yet.
    fn send_request(&mut self, ty: ResourceType, now: Instant) {
        let timeout = self.config.does_not_exist_timeout;
        let state = self.types.entry(ty).or_default();
        for entry in state.resources.values_mut() {
            if entry.cached.is_none() && !entry.does_not_exist && entry.dne_deadline.is_none() {
                entry.dne_deadline = Some(now + timeout);
            }
        }
        let names = state.resources.keys().cloned().collect();
        let version = state.version.clone();
        let nonce = state.nonce.clone();
        self.push_request(ty, names, version, nonce, None);
    }

    fn push_request(
        &mut self,
        ty: ResourceType,
        resource_names: Vec<String>,
        version_info: String,
        response_nonce: String,
        error_detail: Option<RpcStatus>,
    ) {
        let node = if self.node_sent {
            None
        } else {
            self.node_sent = true;
            Some(self.config.node.clone())
        };
        self.actions.push(Action::Send(Box::new(DiscoveryRequest {
            version_info,
            node,
            resource_names,
            type_url: ty.type_url().to_owned(),
            response_nonce,
            error_detail,
            ..Default::default()
        })));
    }
}

fn nack_status(message: &str) -> RpcStatus {
    RpcStatus {
        code: grpc_compio::Code::InvalidArgument as i32,
        message: message.to_owned(),
        details: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::envoy::config::listener::v3 as listener_pb;
    use crate::resource::cluster::tests::eds_cluster;
    use crate::resource::listener::tests::{hcm_rds, listener_pb};
    use crate::resource::testutil::any;
    use crate::resource::{Listener, RouteConfiguration};

    const DNE: Duration = Duration::from_secs(15);

    fn config(ignore_resource_deletion: bool) -> Config {
        Config {
            node: core_pb::Node {
                id: "node".into(),
                ..Default::default()
            },
            ignore_resource_deletion,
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
        sent: Vec<DiscoveryRequest>,
        events: Vec<(WatcherId, Event)>,
    }

    fn out(s: &mut AdsState) -> Out {
        let mut o = Out::default();
        for a in s.take_actions() {
            match a {
                Action::StartStream { generation } => o.starts.push(generation),
                Action::Send(r) => o.sent.push(*r),
                Action::Notify { watcher, event } => o.events.push((watcher, event)),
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
        assert!(matches!(&o.events[0], (1, Event::Error(m)) if m.contains("no api_listener")));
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
        // l1 is unchanged from the cache, so no event.
        assert!(o.events.is_empty());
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
        out(&mut s);
        s.on_timer(t0 + DNE - Duration::from_millis(1));
        assert!(out(&mut s).events.is_empty());
        s.on_timer(t0 + DNE);
        let o = out(&mut s);
        assert!(matches!(o.events.as_slice(), [(1, Event::DoesNotExist)]));
        assert_eq!(s.poll_timeout(), None);

        // A new watcher hears it at once.
        s.watch(LDS, "missing", 2, t0 + DNE);
        assert!(matches!(
            out(&mut s).events.as_slice(),
            [(2, Event::DoesNotExist)]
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
                assert!(o.events.is_empty());
            } else {
                assert!(matches!(o.events.as_slice(), [(1, Event::DoesNotExist)]));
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

    #[test]
    fn reconnect_after_response_resubscribes_at_once() {
        let t0 = Instant::now();
        let mut s = AdsState::new(config(false));
        s.watch(LDS, "l1", 1, t0);
        s.watch(LDS, "l2", 2, t0);
        s.watch(ResourceType::Cluster, "c1", 3, t0);
        out(&mut s);
        s.on_response(1, response(LDS, "v1", "n1", vec![listener("l1", "r")]), t0);
        out(&mut s);

        s.on_stream_closed(1, "reset", t0, 0);
        let o = out(&mut s);
        // Every watcher hears the error; l1 keeps its cache.
        assert_eq!(o.events.len(), 3);
        assert!(
            o.events
                .iter()
                .all(|(_, e)| matches!(e, Event::Error(m) if m.contains("reset")))
        );
        assert_eq!(o.starts, vec![2]);
        // Both types are resubscribed with the last accepted version and no
        // nonce; the node goes with the first request.
        assert_eq!(o.sent.len(), 2);
        let lds = o
            .sent
            .iter()
            .find(|r| r.type_url == LDS.type_url())
            .unwrap();
        assert_eq!(lds.resource_names, vec!["l1", "l2"]);
        assert_eq!(lds.version_info, "v1");
        assert_eq!(lds.response_nonce, "");
        assert!(o.sent[0].node.is_some());
        assert!(o.sent[1].node.is_none());
        // Only names without data have timers again.
        assert_eq!(s.poll_timeout(), Some(t0 + DNE));

        // Events for the old stream are ignored.
        s.on_response(1, response(LDS, "v9", "n9", vec![listener("l2", "r")]), t0);
        assert!(out(&mut s).sent.is_empty());
        s.on_stream_closed(1, "late", t0, 0);
        assert!(out(&mut s).starts.is_empty());

        // The cached l1 is still served to new watchers.
        s.watch(LDS, "l1", 4, t0);
        let o = out(&mut s);
        assert!(listener_of(&o.events[0].1).name == "l1");
    }

    #[test]
    fn reconnect_without_response_backs_off() {
        let t0 = Instant::now();
        let mut s = AdsState::new(config(false));
        s.watch(LDS, "l1", 1, t0);
        out(&mut s);
        // Middle of the jitter range: exactly the base delay.
        let mid = 1u64 << 63;
        s.on_stream_closed(1, "refused", t0, mid);
        let o = out(&mut s);
        assert!(o.starts.is_empty());
        assert_eq!(s.poll_timeout(), Some(t0 + Duration::from_secs(1)));
        // No timers run while disconnected.
        s.on_timer(t0 + Duration::from_millis(999));
        assert!(out(&mut s).events.is_empty());

        // A watch during backoff waits for the stream.
        s.watch(LDS, "l2", 2, t0);
        assert!(out(&mut s).sent.is_empty());

        let t1 = t0 + Duration::from_secs(1);
        s.on_timer(t1);
        let o = out(&mut s);
        assert_eq!(o.starts, vec![2]);
        assert_eq!(o.sent[0].resource_names, vec!["l1", "l2"]);

        // The next failure waits 1.6x longer; then 2.56x.
        s.on_stream_closed(2, "refused", t1, mid);
        assert_eq!(s.poll_timeout(), Some(t1 + Duration::from_millis(1600)));
        let t2 = t1 + Duration::from_millis(1600);
        s.on_timer(t2);
        s.on_stream_closed(3, "refused", t2, mid);
        assert_eq!(s.poll_timeout(), Some(t2 + Duration::from_millis(2560)));
        // Jitter stays within 20%.
        let t3 = t2 + Duration::from_millis(2560);
        s.on_timer(t3);
        s.on_stream_closed(4, "refused", t3, 0);
        let low = s.poll_timeout().unwrap() - t3;
        assert!(low >= Duration::from_millis(4096).mul_f64(0.8) - Duration::from_millis(1));
        assert!(low < Duration::from_millis(4096));

        // A response resets the backoff.
        let t4 = t3 + Duration::from_secs(10);
        s.on_timer(t4);
        out(&mut s);
        s.on_response(5, response(LDS, "v1", "n1", vec![]), t4);
        s.on_stream_closed(5, "x", t4, mid);
        // Got a response: reconnect at once.
        assert_eq!(out(&mut s).starts, vec![6]);
        s.on_stream_closed(6, "x", t4, mid);
        assert_eq!(s.poll_timeout(), Some(t4 + Duration::from_secs(1)));
    }

    #[test]
    fn dump_reports_each_resource() {
        let t0 = Instant::now();
        let mut s = AdsState::new(config(false));
        for (i, n) in ["acked", "nacked", "missing", "waiting"].iter().enumerate() {
            s.watch(LDS, n, i as u64, t0);
        }
        s.on_response(
            1,
            response(
                LDS,
                "v1",
                "n1",
                vec![listener("acked", "r"), listener("nacked", "r")],
            ),
            t0,
        );
        s.on_response(
            1,
            response(
                LDS,
                "v2",
                "n2",
                vec![listener("acked", "r"), bad_listener("nacked")],
            ),
            t0,
        );
        s.on_timer(t0 + DNE);
        s.watch(LDS, "waiting", 9, t0 + DNE);
        s.unwatch(3, t0 + DNE);
        let d: BTreeMap<_, _> = s.dump().into_iter().map(|d| (d.name.clone(), d)).collect();
        assert_eq!(d["acked"].status, ResourceStatus::Acked);
        assert_eq!(d["acked"].version, "v2");
        assert!(d["acked"].raw.is_some());
        assert_eq!(d["nacked"].status, ResourceStatus::Nacked);
        let (details, version) = d["nacked"].nack.clone().unwrap();
        assert!(details.contains("no api_listener"));
        assert_eq!(version, "v2");
        // The last good version is still cached.
        assert_eq!(d["nacked"].version, "v1");
        assert_eq!(d["missing"].status, ResourceStatus::DoesNotExist);
        assert_eq!(d["waiting"].status, ResourceStatus::DoesNotExist);
        assert_eq!(d.len(), 4);
    }

    #[test]
    fn backoff_is_capped() {
        let mut s = AdsState::new(config(false));
        let mut d = Duration::ZERO;
        for _ in 0..30 {
            d = s.next_backoff(1u64 << 63);
        }
        assert_eq!(d, Duration::from_secs(120));
    }
}
