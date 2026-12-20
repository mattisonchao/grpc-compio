//! The xDS transport protocol for the management servers of one authority,
//! as a sans-IO state machine: the state-of-the-world variant over ADS, with
//! fallback between servers ([gRFC A71]).
//!
//! It owns the subscriptions, the cache, the version and nonce of each type
//! on each server, the does-not-exist timers and the reconnect backoff. Its
//! driver feeds it watches, stream events and the time, and carries out the
//! [`Action`]s it returns: open or close a stream, send a request, tell a
//! watcher.
//!
//! Failures follow [gRFC A57]. A stream that ends before any response is a
//! connectivity error: every watcher hears it (watchers that have data keep
//! using it), and the next attempt backs off. A stream that ends after a
//! response is not an error: servers close streams in normal operation, so
//! the client reconnects at once and says nothing. The does-not-exist timer
//! of a resource starts only once its subscription is on a stream that
//! reached the server, and on each new stream only for resources without
//! data.
//!
//! The servers are in priority order. The client talks to the first one.
//! When the server it uses fails before answering and some subscribed
//! resource has no data yet, it falls back to the next server, while the
//! higher-priority ones keep retrying; the first response from a
//! higher-priority server makes it the one in use again, and the streams to
//! the lower ones close.
//!
//! [gRFC A57]: https://github.com/grpc/proposal/blob/master/A57-xds-client-failure-mode-behavior.md
//! [gRFC A71]: https://github.com/grpc/proposal/blob/master/A71-xds-fallback.md

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::service::discovery::v3::{DiscoveryRequest, DiscoveryResponse};
use crate::pb::google::rpc::Status as RpcStatus;
use crate::resource::{AnyResource, DecodeContext, ResourceType};

/// A watcher, as the driver names it.
pub(crate) type WatcherId = u64;

/// A server of the list, by its index (0 is the highest priority).
pub(crate) type ServerIndex = usize;

/// What a watcher is told.
#[derive(Clone, Debug)]
pub(crate) enum Event {
    /// A new or changed resource.
    Resource(AnyResource),
    /// The resource does not exist (timer, or deleted by the server).
    DoesNotExist,
    /// The server sent an invalid version of the resource, or the stream
    /// failed before any response. A cached resource stays in use.
    Error(Rc<str>),
}

/// What the driver must do, in order.
#[derive(Debug)]
pub(crate) enum Action {
    /// Drop any stream to `server` and open a new one with this
    /// generation. Later events for older generations are ignored.
    StartStream {
        server: ServerIndex,
        generation: u64,
    },
    /// Drop the stream to `server`.
    CloseStream { server: ServerIndex },
    /// Send a request on the stream to `server`.
    Send {
        server: ServerIndex,
        request: Box<DiscoveryRequest>,
    },
    /// Tell a watcher something.
    Notify { watcher: WatcherId, event: Event },
    /// Whether `server` has a working ADS stream changed (gRFC A78's
    /// `grpc.xds_client.connected`): true when its first stream starts
    /// and on the first response after a failure, false when a stream
    /// fails before any response. False is a server failure (gRFC A57).
    Connected {
        server: ServerIndex,
        connected: bool,
    },
    /// A response from `server` had `valid` valid and `invalid` invalid
    /// resources of type `ty` (gRFC A78's resource update counters).
    ResourceUpdates {
        server: ServerIndex,
        ty: ResourceType,
        valid: u64,
        invalid: u64,
    },
}

/// Settings of the state machine.
#[derive(Debug, Clone)]
pub(crate) struct Config {
    /// The node sent in the first request on each stream.
    pub(crate) node: core_pb::Node,
    /// Per server, in priority order: keep resources it stops sending
    /// (gRFC A53). Its length is the number of servers.
    pub(crate) ignore_resource_deletion: Vec<bool>,
    /// Per server, in the same order: whether it is trusted (the
    /// `trusted_xds_server` feature, gRFC A81), which lets its routes rewrite
    /// authorities.
    pub(crate) trusted_xds_server: Vec<bool>,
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
    /// No stream.
    Idle,
    /// A stream is open (or opening).
    Open {
        generation: u64,
        /// Whether the stream reached the server: the channel connected and
        /// the call started sending. Does-not-exist timers run only from
        /// then on (gRFC A57).
        connected: bool,
        /// Whether a response arrived on it; if so a failure reconnects at
        /// once and is not an error.
        got_response: bool,
    },
    /// Waiting to reconnect.
    Backoff { until: Instant },
}

/// One server: its stream and what the client told it.
#[derive(Debug)]
struct Server {
    stream: StreamState,
    /// Whether the node was sent on the current stream.
    node_sent: bool,
    backoff_next: Duration,
    /// Why its last stream failed before any response; cleared by a
    /// response. Watchers that subscribe meanwhile are told at once.
    last_error: Option<Rc<str>>,
    /// Per type: the last version accepted from this server, and the last
    /// nonce on the current stream.
    versions: BTreeMap<ResourceType, (String, String)>,
    /// What validating this server's resources needs: the shared context,
    /// and whether the server is trusted.
    decode: DecodeContext,
    /// Whether it has a working stream, as last reported; `None` before
    /// its first stream.
    healthy: Option<bool>,
}

impl Server {
    fn is_open(&self) -> bool {
        matches!(self.stream, StreamState::Open { .. })
    }

    fn is_connected(&self) -> bool {
        matches!(
            self.stream,
            StreamState::Open {
                connected: true,
                ..
            }
        )
    }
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
    resources: BTreeMap<String, Entry>,
}

/// The protocol state for the servers of one authority.
pub(crate) struct AdsState {
    config: Config,
    types: BTreeMap<ResourceType, TypeState>,
    watchers: HashMap<WatcherId, (ResourceType, String)>,
    servers: Vec<Server>,
    /// The server whose data is used.
    active: ServerIndex,
    generation: u64,
    actions: Vec<Action>,
}

impl AdsState {
    pub(crate) fn new(config: Config) -> Self {
        let servers = (0..config.ignore_resource_deletion.len().max(1))
            .map(|i| Server {
                stream: StreamState::Idle,
                node_sent: false,
                backoff_next: config.backoff.initial,
                last_error: None,
                versions: BTreeMap::new(),
                decode: DecodeContext {
                    trusted_xds_server: config.trusted_xds_server.get(i).copied().unwrap_or(false),
                    ..config.decode.clone()
                },
                healthy: None,
            })
            .collect();
        AdsState {
            config,
            types: BTreeMap::new(),
            watchers: HashMap::new(),
            servers,
            active: 0,
            generation: 0,
            actions: Vec::new(),
        }
    }

    /// The actions to carry out, in order.
    pub(crate) fn take_actions(&mut self) -> Vec<Action> {
        std::mem::take(&mut self.actions)
    }

    /// The server whose data is in use.
    #[cfg(test)]
    pub(crate) fn active_server(&self) -> ServerIndex {
        self.active
    }

    /// The next time [`on_timer`](Self::on_timer) must run.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        let backoff = self
            .servers
            .iter()
            .filter_map(|s| match s.stream {
                StreamState::Backoff { until } => Some(until),
                _ => None,
            })
            .min();
        // Timers only run while the server in use is connected.
        let dne = if self.servers[self.active].is_connected() {
            self.types
                .values()
                .flat_map(|t| t.resources.values())
                .filter_map(|e| e.dne_deadline)
                .min()
        } else {
            None
        };
        [backoff, dne].into_iter().flatten().min()
    }

    fn started(&self) -> bool {
        self.servers
            .iter()
            .any(|s| !matches!(s.stream, StreamState::Idle))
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
        } else if let Some(error) = &self.servers[self.active].last_error {
            // The server in use is unreachable: say why rather than leave
            // the watcher waiting (gRFC A57).
            self.actions.push(Action::Notify {
                watcher: id,
                event: Event::Error(error.clone()),
            });
        }
        if new_name {
            if !self.started() {
                self.start_stream(0, now);
            } else {
                // Every connected server hears it; servers backing off hear
                // it when they reconnect.
                for i in 0..self.servers.len() {
                    if self.servers[i].is_open() {
                        self.send_request(i, ty, now);
                    }
                }
            }
        }
    }

    /// Removes a watcher. The last watcher of a name unsubscribes it.
    pub(crate) fn unwatch(&mut self, id: WatcherId, now: Instant) {
        let Some((ty, name)) = self.watchers.remove(&id) else {
            return;
        };
        let Some(state) = self.types.get_mut(&ty) else {
            return; // coverage: unreachable (a watcher's type entry is never removed)
        };
        let Some(entry) = state.resources.get_mut(&name) else {
            return; // coverage: unreachable (a resource goes only with its last watcher, whose id is already gone)
        };
        entry.watchers.retain(|w| *w != id);
        if entry.watchers.is_empty() {
            state.resources.remove(&name);
            for i in 0..self.servers.len() {
                if self.servers[i].is_open() {
                    self.send_request(i, ty, now);
                }
            }
        }
    }

    fn server_of(&self, generation: u64) -> Option<ServerIndex> {
        self.servers.iter().position(
            |s| matches!(s.stream, StreamState::Open { generation: g, .. } if g == generation),
        )
    }

    /// The stream of `generation` reached the server: the channel connected
    /// and the call started sending its requests. The does-not-exist timers
    /// of the server in use start now (gRFC A57).
    pub(crate) fn on_stream_connected(&mut self, generation: u64, now: Instant) {
        let Some(server) = self.server_of(generation) else {
            return;
        };
        self.mark_connected(server, now);
    }

    fn mark_connected(&mut self, server: ServerIndex, now: Instant) {
        if let StreamState::Open { connected, .. } = &mut self.servers[server].stream {
            if *connected {
                return;
            }
            *connected = true;
        } // coverage: unreachable (mark_connected runs only for a server with an open stream)
        if server == self.active {
            self.start_timers(now);
        }
    }

    /// Starts the does-not-exist timers of resources that have neither data
    /// nor an answer, and no timer yet.
    fn start_timers(&mut self, now: Instant) {
        let timeout = self.config.does_not_exist_timeout;
        for entry in self
            .types
            .values_mut()
            .flat_map(|t| t.resources.values_mut())
        {
            if entry.cached.is_none() && !entry.does_not_exist && entry.dne_deadline.is_none() {
                entry.dne_deadline = Some(now + timeout);
            }
        }
    }

    /// A response arrived on the stream of `generation`.
    pub(crate) fn on_response(&mut self, generation: u64, resp: DiscoveryResponse, now: Instant) {
        let Some(server) = self.server_of(generation) else {
            return;
        };
        // A response proves the stream reached the server.
        self.mark_connected(server, now);
        if let StreamState::Open { got_response, .. } = &mut self.servers[server].stream {
            *got_response = true;
        } // coverage: unreachable (responses come only on an open stream)
        self.servers[server].backoff_next = self.config.backoff.initial;
        self.servers[server].last_error = None;
        self.set_healthy(server, true);

        // A higher-priority server is back: use it, and close the lower ones.
        if server < self.active {
            for i in server + 1..self.servers.len() {
                if !matches!(self.servers[i].stream, StreamState::Idle) {
                    self.servers[i].stream = StreamState::Idle;
                    self.servers[i].versions.clear();
                    self.actions.push(Action::CloseStream { server: i });
                }
            }
            self.active = server;
            self.start_timers(now);
        }

        let Some(ty) = ResourceType::from_type_url(&resp.type_url) else {
            // A type we never asked for: NACK it as is.
            self.actions.push(Action::Send {
                server,
                request: Box::new(DiscoveryRequest {
                    type_url: resp.type_url.clone(),
                    response_nonce: resp.nonce,
                    error_detail: Some(nack_status(&format!(
                        "unsupported resource type {:?}",
                        resp.type_url
                    ))),
                    ..Default::default()
                }),
            });
            return;
        };

        let ignore_deletion = self.config.ignore_resource_deletion[server];
        let state = self.types.entry(ty).or_default();
        let (_, nonce) = self.servers[server].versions.entry(ty).or_default();
        *nonce = resp.nonce.clone();

        let mut errors = Vec::new();
        let mut seen = std::collections::HashSet::new();
        // `grpc.xds.update`: under compio-sim a fault rule can reject every
        // resource of the update, which NACKs it.
        #[cfg(compio_sim)]
        let injected = match grpc_compio::rt::sim::fault::hit(
            grpc_compio::rt::sim::fault::Site::XdsUpdate,
            None,
        ) {
            Some(grpc_compio::rt::sim::fault::Fault::Status(status)) => {
                Some(status.message().to_owned())
            }
            _ => None,
        };
        let (mut valid, mut invalid) = (0, 0);
        for (i, any) in resp.resources.iter().enumerate() {
            let (name, result) = match ty.decode(any, &self.servers[server].decode) {
                Ok(r) => r,
                Err(e) => {
                    invalid += 1;
                    errors.push(format!("resource {i}: {e}"));
                    continue;
                }
            };
            #[cfg(compio_sim)]
            let result = match &injected {
                Some(message) => Err(crate::resource::ValidationError::new(message.clone())),
                None => result,
            };
            if !seen.insert(name.clone()) {
                invalid += 1;
                errors.push(format!("resource {name:?} appears twice"));
                continue;
            }
            if result.is_ok() {
                valid += 1;
            } else {
                invalid += 1;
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
        if valid + invalid > 0 {
            self.actions.push(Action::ResourceUpdates {
                server,
                ty,
                valid,
                invalid,
            });
        }

        if ty.is_all_resources_required_in_sotw() && !ignore_deletion {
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

        let (version, nonce) = self.servers[server].versions.entry(ty).or_default();
        let error_detail = if errors.is_empty() {
            *version = resp.version_info;
            None
        } else {
            Some(nack_status(&errors.join("; ")))
        };
        let names = state.resources.keys().cloned().collect();
        let (version, nonce) = (version.clone(), nonce.clone());
        self.push_request(server, ty, names, version, nonce, error_detail);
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

    /// The number of subscribed resources by authority, cache state and
    /// type, as gRFC A78's `grpc.xds_client.resources` counts them. The
    /// authority of a name that isn't an `xdstp:` name is `#old`.
    pub(crate) fn resource_counts(&self) -> BTreeMap<(String, &'static str, ResourceType), i64> {
        let mut out = BTreeMap::new();
        for (ty, state) in &self.types {
            for (name, e) in &state.resources {
                let authority = match name.strip_prefix("xdstp://") {
                    Some(rest) => rest.split('/').next().unwrap_or_default(),
                    None => "#old",
                };
                let cache_state = match (&e.nack, &e.cached) {
                    (Some(_), Some(_)) => "nacked_but_cached",
                    (Some(_), None) => "nacked",
                    (None, Some(_)) => "acked",
                    (None, None) if e.does_not_exist => "does_not_exist",
                    (None, None) => "requested",
                };
                *out.entry((authority.to_owned(), cache_state, *ty))
                    .or_default() += 1;
            }
        }
        out
    }

    /// Reports whether `server` has a working stream, when that changed.
    fn set_healthy(&mut self, server: ServerIndex, healthy: bool) {
        let s = &mut self.servers[server];
        if s.healthy != Some(healthy) {
            s.healthy = Some(healthy);
            self.actions.push(Action::Connected {
                server,
                connected: healthy,
            });
        }
    }

    /// Whether a subscribed resource has neither data nor an answer.
    fn missing_data(&self) -> bool {
        self.types
            .values()
            .flat_map(|t| t.resources.values())
            .any(|e| e.cached.is_none() && !e.does_not_exist)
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
        let Some(server) = self.server_of(generation) else {
            return;
        };
        let got_response = matches!(
            self.servers[server].stream,
            StreamState::Open {
                got_response: true,
                ..
            }
        );
        for (_, nonce) in self.servers[server].versions.values_mut() {
            nonce.clear();
        }
        if server == self.active {
            // Timers only run while the server in use is up; the next
            // stream starts them again for resources still without data.
            for entry in self
                .types
                .values_mut()
                .flat_map(|t| t.resources.values_mut())
            {
                entry.dne_deadline = None;
            }
        }
        if got_response {
            // Not an error: servers end streams in normal operation (to
            // rebalance, or at a maximum connection age). Try again
            // straight away (gRFC A57).
            self.servers[server].backoff_next = self.config.backoff.initial;
            self.start_stream(server, now);
            return;
        }
        // It never answered: a connectivity error, which every watcher
        // hears. Those with data keep using it.
        let msg: Rc<str> = Rc::from(format!("xDS stream failed: {reason}").as_str());
        self.servers[server].last_error = Some(msg.clone());
        if server == self.active {
            for entry in self.types.values().flat_map(|t| t.resources.values()) {
                for w in &entry.watchers {
                    self.actions.push(Action::Notify {
                        watcher: *w,
                        event: Event::Error(msg.clone()),
                    });
                }
            }
        }
        self.set_healthy(server, false);
        let delay = self.next_backoff(server, random);
        self.servers[server].stream = StreamState::Backoff { until: now + delay };
        // It never answered: fall back to the next server if some resource
        // still has no data (gRFC A71).
        if server == self.active && server + 1 < self.servers.len() && self.missing_data() {
            self.active = server + 1;
            if matches!(self.servers[self.active].stream, StreamState::Idle) {
                self.start_stream(self.active, now);
            } // coverage: unreachable (servers after the active one are always idle)
        }
    }

    /// Runs what is due at `now`: reconnects and does-not-exist timers.
    pub(crate) fn on_timer(&mut self, now: Instant) {
        for i in 0..self.servers.len() {
            if let StreamState::Backoff { until } = self.servers[i].stream
                && until <= now
            {
                self.start_stream(i, now);
            }
        }
        if !self.servers[self.active].is_connected() {
            return;
        }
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

    pub(crate) fn next_backoff(&mut self, server: ServerIndex, random: u64) -> Duration {
        let b = self.config.backoff;
        let s = &mut self.servers[server];
        let base = s.backoff_next;
        s.backoff_next = base.mul_f64(b.multiplier).min(b.max);
        // A factor in [1 - jitter, 1 + jitter].
        let unit = (random >> 11) as f64 / (1u64 << 53) as f64;
        base.mul_f64(1.0 + b.jitter * (2.0 * unit - 1.0))
    }

    fn start_stream(&mut self, server: ServerIndex, now: Instant) {
        if self.servers[server].healthy.is_none() {
            self.set_healthy(server, true);
        }
        self.generation += 1;
        let s = &mut self.servers[server];
        s.stream = StreamState::Open {
            generation: self.generation,
            connected: false,
            got_response: false,
        };
        s.node_sent = false;
        self.actions.push(Action::StartStream {
            server,
            generation: self.generation,
        });
        let types: Vec<_> = self
            .types
            .iter()
            .filter(|(_, s)| !s.resources.is_empty())
            .map(|(t, _)| *t)
            .collect();
        for ty in types {
            self.send_request(server, ty, now);
        }
    }

    /// Sends the current subscription of `ty` to `server`; on the server in
    /// use, if its stream reached the server, starts the timers of names
    /// that have no answer yet. (Otherwise they start once it does.)
    fn send_request(&mut self, server: ServerIndex, ty: ResourceType, now: Instant) {
        let timeout = self.config.does_not_exist_timeout;
        let connected = self.servers[server].is_connected();
        let state = self.types.entry(ty).or_default();
        if server == self.active && connected {
            for entry in state.resources.values_mut() {
                if entry.cached.is_none() && !entry.does_not_exist && entry.dne_deadline.is_none() {
                    entry.dne_deadline = Some(now + timeout);
                }
            }
        }
        let names = state.resources.keys().cloned().collect();
        let (version, nonce) = self.servers[server]
            .versions
            .get(&ty)
            .cloned()
            .unwrap_or_default();
        self.push_request(server, ty, names, version, nonce, None);
    }

    fn push_request(
        &mut self,
        server: ServerIndex,
        ty: ResourceType,
        resource_names: Vec<String>,
        version_info: String,
        response_nonce: String,
        error_detail: Option<RpcStatus>,
    ) {
        let s = &mut self.servers[server];
        let node = if s.node_sent {
            None
        } else {
            s.node_sent = true;
            Some(self.config.node.clone())
        };
        self.actions.push(Action::Send {
            server,
            request: Box::new(DiscoveryRequest {
                version_info,
                node,
                resource_names,
                type_url: ty.type_url().to_owned(),
                response_nonce,
                error_detail,
                ..Default::default()
            }),
        });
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
            ignore_resource_deletion: vec![ignore_resource_deletion],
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
        s.on_stream_connected(1, t0);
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

        let t1 = t0 + Duration::from_secs(5);
        s.on_stream_closed(1, "reset", t1, 0);
        let o = out(&mut s);
        // Not an error after a response (gRFC A57): nobody hears of it, and
        // l1 keeps its cache.
        assert!(o.events.is_empty(), "{:?}", o.events);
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
        // Once the new stream reaches the server, only names without data
        // have timers again, counted afresh.
        assert_eq!(s.poll_timeout(), None);
        s.on_stream_connected(2, t1);
        assert_eq!(s.poll_timeout(), Some(t1 + DNE));
        s.on_timer(t1 + DNE);
        let o = out(&mut s);
        let mut dne: Vec<_> = o
            .events
            .iter()
            .filter(|(_, e)| matches!(e, Event::DoesNotExist))
            .map(|(w, _)| *w)
            .collect();
        dne.sort();
        assert_eq!(dne, [2, 3]);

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

    /// gRFC A57: the does-not-exist timer starts once the subscription is on
    /// a stream that reached the server, not while the channel connects;
    /// a stream that fails before answering starts it afresh on the next.
    #[test]
    fn does_not_exist_timers_wait_for_the_stream_to_reach_the_server() {
        let t0 = Instant::now();
        let mut s = AdsState::new(config(false));
        s.watch(LDS, "l1", 1, t0);
        assert_eq!(out(&mut s).sent.len(), 1);
        // Still connecting, for much longer than the timeout.
        let t1 = t0 + 10 * DNE;
        assert_eq!(s.poll_timeout(), None);
        s.on_timer(t1);
        assert!(out(&mut s).events.is_empty());

        // Connected: the timer counts from now.
        s.on_stream_connected(1, t1);
        assert_eq!(s.poll_timeout(), Some(t1 + DNE));
        // A name subscribed on the connected stream starts at once.
        let t2 = t1 + Duration::from_secs(1);
        s.watch(LDS, "l2", 2, t2);
        out(&mut s);
        // A second "connected" for the same stream changes nothing.
        s.on_stream_connected(1, t2);
        assert_eq!(s.poll_timeout(), Some(t1 + DNE));

        // The stream fails before any answer: no timer while it is down,
        // nor while the next one connects.
        let t3 = t1 + Duration::from_secs(10);
        s.on_stream_closed(1, "refused", t3, MID);
        out(&mut s);
        assert_eq!(s.poll_timeout(), Some(t3 + Duration::from_secs(1)));
        let t4 = t3 + Duration::from_secs(1);
        s.on_timer(t4);
        assert_eq!(out(&mut s).starts, [2]);
        assert_eq!(s.poll_timeout(), None);
        s.on_timer(t4 + 2 * DNE);
        assert!(out(&mut s).events.is_empty());
        // Connected again: both timers start afresh.
        let t5 = t4 + 2 * DNE;
        s.on_stream_connected(2, t5);
        assert_eq!(s.poll_timeout(), Some(t5 + DNE));
        s.on_timer(t5 + DNE);
        let o = out(&mut s);
        assert_eq!(o.events.len(), 2);
        assert!(
            o.events
                .iter()
                .all(|(_, e)| matches!(e, Event::DoesNotExist))
        );

        // A late "connected" of an old stream is ignored.
        s.on_stream_connected(1, t5);
        assert!(out(&mut s).events.is_empty());
    }

    /// gRFC A57: a stream that ends before any response is a connectivity
    /// error every watcher hears, with the reason; watchers with data keep
    /// it. One that ends after a response is not an error.
    #[test]
    fn only_a_stream_failing_before_any_response_is_an_error() {
        let t0 = Instant::now();
        let mut s = AdsState::new(config(false));
        s.watch(LDS, "l1", 1, t0);
        s.watch(ResourceType::Cluster, "c1", 2, t0);
        out(&mut s);
        s.on_response(1, response(LDS, "v1", "n1", vec![listener("l1", "r")]), t0);
        out(&mut s);

        // After a response: quiet, and straight back.
        s.on_stream_closed(1, "max connection age", t0, MID);
        let o = out(&mut s);
        assert!(o.events.is_empty());
        assert_eq!(o.starts, [2]);

        // Before any response: every watcher hears why, the one with data
        // too, and the data stays.
        s.on_stream_closed(2, "connection refused", t0, MID);
        let o = out(&mut s);
        let mut told: Vec<_> = o
            .events
            .iter()
            .map(|(w, e)| match e {
                Event::Error(m) => {
                    assert!(m.contains("connection refused"), "{m}");
                    *w
                }
                other => panic!("{other:?}"),
            })
            .collect();
        told.sort();
        assert_eq!(told, [1, 2]);
        let d: BTreeMap<_, _> = s.dump().into_iter().map(|d| (d.name.clone(), d)).collect();
        assert_eq!(d["l1"].status, ResourceStatus::Acked);

        // A watcher of a name without data, arriving while the server is
        // unreachable, hears why at once; one of a cached name gets the
        // data.
        s.watch(LDS, "l3", 3, t0);
        let o = out(&mut s);
        assert!(matches!(&o.events[..], [(3, Event::Error(m))] if m.contains("refused")));
        s.watch(LDS, "l1", 4, t0);
        let o = out(&mut s);
        assert!(matches!(&o.events[..], [(4, Event::Resource(_))]));

        // Reconnected, and still unanswered: the error stands.
        s.on_timer(t0 + Duration::from_secs(1));
        out(&mut s);
        s.on_stream_connected(3, t0 + Duration::from_secs(1));
        s.watch(LDS, "l5", 5, t0 + Duration::from_secs(1));
        assert!(matches!(&out(&mut s).events[..], [(5, Event::Error(_))]));
        // A response clears it.
        s.on_response(3, response(LDS, "v1", "n2", vec![listener("l1", "r")]), t0);
        out(&mut s);
        s.watch(LDS, "l6", 6, t0);
        assert!(out(&mut s).events.is_empty());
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

    fn servers(n: usize) -> AdsState {
        let mut c = config(false);
        c.ignore_resource_deletion = vec![false; n];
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

    const MID: u64 = 1 << 63;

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
            c.ignore_resource_deletion = vec![false; 2];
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
}
