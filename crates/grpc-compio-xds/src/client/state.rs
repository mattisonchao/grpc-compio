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
//! Data errors follow [gRFC A88] when `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING`
//! is on: a rejected version, the deletion of a listener or cluster, and an
//! error the server reports for a resource (xRFC TP3) leave a cached resource
//! in place and reach its watchers as ambient errors, unless the server has
//! the `fail_on_data_errors` feature: then the cached resource is dropped and
//! its watchers stop using it. Without the variable (the default, as in C++)
//! they follow [`DataErrorPolicy`]'s pre-A88 rules.
//!
//! [gRFC A57]: https://github.com/grpc/proposal/blob/master/A57-xds-client-failure-mode-behavior.md
//! [gRFC A71]: https://github.com/grpc/proposal/blob/master/A71-xds-fallback.md
//! [gRFC A88]: https://github.com/grpc/proposal/blob/master/A88-xds-data-error-handling.md

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use grpc_compio::Code;

use super::XdsError;
use crate::bootstrap::{
    FEATURE_FAIL_ON_DATA_ERRORS, FEATURE_IGNORE_RESOURCE_DELETION,
    FEATURE_RESOURCE_TIMER_IS_TRANSIENT_ERROR, ServerConfig,
};
use crate::pb::envoy::config::core::v3 as core_pb;
use crate::pb::envoy::service::discovery::v3::{DiscoveryRequest, DiscoveryResponse};
use crate::pb::google::rpc::Status as RpcStatus;
use crate::resource::{AnyResource, DecodeContext, ResourceType};

/// A watcher, as the driver names it.
pub(crate) type WatcherId = u64;

/// A server of the list, by its index (0 is the highest priority).
pub(crate) type ServerIndex = usize;

/// What a watcher is told (gRFC A88's two callbacks).
#[derive(Clone, Debug)]
pub(crate) enum Event {
    /// A new or changed resource.
    Resource(AnyResource),
    /// No resource to use: stop using any earlier one.
    Error(XdsError),
    /// An error that leaves the cached resource in use.
    Ambient(XdsError),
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
    /// Per server, in priority order: how it handles data errors. Its
    /// length is the number of servers.
    pub(crate) data_errors: Vec<DataErrorPolicy>,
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

/// How one server's data errors are handled. gRFC A88 is behind
/// `GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING`, off by default as in C++;
/// without it the client behaves as before A88: a rejected version keeps the
/// cached resource, a deleted listener or cluster is dropped unless the server
/// has the `ignore_resource_deletion` feature (gRFC A53), errors the server
/// reports for resources are ignored, and the timer means the resource does
/// not exist.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DataErrorPolicy {
    /// Whether errors the server reports for resources (xRFC TP3) are read.
    pub(crate) resource_errors: bool,
    /// Whether a rejected version or a `NOT_FOUND` or `PERMISSION_DENIED`
    /// error from the server drops the cached resource (the
    /// `fail_on_data_errors` feature).
    pub(crate) drop_on_data_error: bool,
    /// Whether the deletion of a listener or cluster drops it.
    pub(crate) drop_on_deletion: bool,
    /// Whether the resource timer only catches a slow server (the
    /// `resource_timer_is_transient_error` feature): it runs twice as long
    /// and reports `UNAVAILABLE`.
    pub(crate) resource_timer_is_transient: bool,
}

impl DataErrorPolicy {
    /// The policy for `server`, with gRFC A88 on or off.
    pub(crate) fn new(server: &ServerConfig, a88: bool) -> Self {
        let fail = server.has_feature(FEATURE_FAIL_ON_DATA_ERRORS);
        DataErrorPolicy {
            resource_errors: a88,
            drop_on_data_error: a88 && fail,
            drop_on_deletion: if a88 {
                fail
            } else {
                !server.has_feature(FEATURE_IGNORE_RESOURCE_DELETION)
            },
            resource_timer_is_transient: a88
                && server.has_feature(FEATURE_RESOURCE_TIMER_IS_TRANSIENT_ERROR),
        }
    }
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
    last_error: Option<XdsError>,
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
    /// The last data error, cleared when a valid version arrives.
    error: Option<EntryError>,
    /// When it is reported as not existing, if still unanswered.
    dne_deadline: Option<Instant>,
    /// The version of the response the cached resource came in.
    version: String,
}

/// A data error on a resource: where gRFC A88's cache entry stands.
#[derive(Debug, Clone)]
struct EntryError {
    state: ErrorState,
    error: XdsError,
    /// The version of the response that brought it; empty for the timer.
    version: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorState {
    /// The timer fired, or the server deleted it.
    DoesNotExist,
    /// Its last version was rejected.
    Nacked,
    /// The server reported an error for it (xRFC TP3).
    ReceivedError,
    /// The timer fired, and the server reports missing resources itself.
    Timeout,
}

impl Entry {
    /// Whether the server answered for it with something other than data (the
    /// timer counts as an answer), so no timer needs to run for it.
    fn answered(&self) -> bool {
        self.error
            .as_ref()
            .is_some_and(|e| e.state != ErrorState::Nacked)
    }

    /// Whether it still waits for its first answer.
    fn waiting(&self) -> bool {
        self.cached.is_none() && !self.answered()
    }

    fn notify(&self, event: &Event, actions: &mut Vec<Action>) {
        for w in &self.watchers {
            actions.push(Action::Notify {
                watcher: *w,
                event: event.clone(),
            });
        }
    }

    /// Records a data error and tells the watchers (gRFC A88): with
    /// `drop_cached` the cached resource goes and the watchers stop using
    /// it; otherwise watchers with data hear an ambient error.
    fn data_error(
        &mut self,
        state: ErrorState,
        error: XdsError,
        version: String,
        drop_cached: bool,
        actions: &mut Vec<Action>,
    ) {
        self.dne_deadline = None;
        if drop_cached {
            self.cached = None;
        }
        let event = if self.cached.is_some() {
            Event::Ambient(error.clone())
        } else {
            Event::Error(error.clone())
        };
        self.error = Some(EntryError {
            state,
            error,
            version,
        });
        self.notify(&event, actions);
    }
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
    /// The last error: its details, and the version of the response that
    /// brought it (the rejected version, for a NACK). Set in every status
    /// but [`Requested`](ResourceStatus::Requested) and
    /// [`Acked`](ResourceStatus::Acked).
    pub nack: Option<(String, String)>,
}

/// Where a subscribed resource stands (gRFC A88's cache entry states).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResourceStatus {
    /// Asked for, no answer yet.
    Requested,
    /// The server does not have it: the timer fired, or the server deleted
    /// it. A deleted resource may still be in use (gRFC A88).
    DoesNotExist,
    /// Accepted.
    Acked,
    /// The last version was rejected; an earlier one may still be in use.
    Nacked,
    /// The server reported an error for it (xRFC TP3); an earlier version
    /// may still be in use.
    ReceivedError,
    /// It did not arrive in time, and the server has the
    /// `resource_timer_is_transient_error` feature (gRFC A88).
    Timeout,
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
        let servers = (0..config.data_errors.len().max(1))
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
}

mod response;
mod stream;
mod watch;

#[cfg(test)]
mod tests;
