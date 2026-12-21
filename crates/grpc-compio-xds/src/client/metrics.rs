//! What the xDS client records about itself (gRFC A78): the recorder it was
//! given, and what each driver reports through it.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use grpc_compio::metrics::{
    CallbackRegistration, CallbackReporter, MetricsRecorder, MetricsScope, XDS_CLIENT_CONNECTED,
    XDS_CLIENT_RESOURCE_UPDATES_INVALID, XDS_CLIENT_RESOURCE_UPDATES_VALID, XDS_CLIENT_RESOURCES,
    XDS_CLIENT_SERVER_FAILURE,
};

use super::state::AdsState;
use crate::resource::ResourceType;

/// A metrics recorder and the target it records.
#[derive(Clone)]
pub(super) struct RecorderSetting {
    pub(super) recorder: Arc<dyn MetricsRecorder>,
    pub(super) target: Arc<str>,
}

impl fmt::Debug for RecorderSetting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsRecorder")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

/// What a driver records its metrics with (gRFC A78). Its gauges are
/// callback gauges (gRFC A79), as in gRPC C++: the plugin reads them from
/// a snapshot when it collects.
pub(super) struct DriverMetrics {
    pub(super) scope: MetricsScope,
    /// The URI of each server, by index: the `grpc.xds.server` label.
    servers: Arc<[String]>,
    snapshot: Snapshot,
    _callback: CallbackRegistration,
}

// Written by the driver as things change, read by the plugin when it
// collects: never on a call's path, so a lock is fine.
#[allow(clippy::disallowed_types)]
type Snapshot = Arc<Mutex<Gauges>>;

/// The values of the gauges.
#[derive(Default)]
struct Gauges {
    /// Per server, whether it is connected, once known.
    connected: Vec<Option<bool>>,
    /// The resource counts, by authority, cache state and type.
    resources: BTreeMap<(String, &'static str, ResourceType), i64>,
}

#[allow(clippy::disallowed_types)]
fn gauges(snapshot: &Snapshot) -> std::sync::MutexGuard<'_, Gauges> {
    snapshot.lock().unwrap_or_else(|e| e.into_inner())
}

impl DriverMetrics {
    /// Records into `scope`, for the servers `servers`.
    pub(super) fn new(scope: MetricsScope, servers: Vec<String>) -> Self {
        let servers: Arc<[String]> = servers.into();
        let snapshot = Snapshot::default();
        let callback = {
            let (snapshot, servers) = (snapshot.clone(), servers.clone());
            scope.register_callback(
                &[&XDS_CLIENT_CONNECTED, &XDS_CLIENT_RESOURCES],
                move |reporter| report(&gauges(&snapshot), &servers, reporter),
            )
        };
        DriverMetrics {
            scope,
            servers,
            snapshot,
            _callback: callback,
        }
    }

    pub(super) fn connected(&self, server: usize, connected: bool) {
        let labels = [self.servers[server].as_str()];
        if self.scope.is_enabled() {
            let mut gauges = gauges(&self.snapshot);
            if gauges.connected.len() <= server {
                gauges.connected.resize(server + 1, None);
            }
            gauges.connected[server] = Some(connected);
        }
        if !connected {
            self.scope
                .add_counter(&XDS_CLIENT_SERVER_FAILURE, 1, &labels, &[]);
        }
    }

    pub(super) fn resource_updates(
        &self,
        server: usize,
        ty: ResourceType,
        valid: u64,
        invalid: u64,
    ) {
        let labels = [self.servers[server].as_str(), type_label(ty)];
        if valid > 0 {
            self.scope
                .add_counter(&XDS_CLIENT_RESOURCE_UPDATES_VALID, valid, &labels, &[]);
        }
        if invalid > 0 {
            self.scope
                .add_counter(&XDS_CLIENT_RESOURCE_UPDATES_INVALID, invalid, &labels, &[]);
        }
    }

    /// Takes the resource counts of `state`.
    pub(super) fn resources(&mut self, state: &AdsState) {
        if self.scope.is_enabled() {
            gauges(&self.snapshot).resources = state.resource_counts();
        }
    }
}

/// Reports the gauges' values, as a plugin collects them.
fn report(gauges: &Gauges, servers: &[String], reporter: &mut dyn CallbackReporter) {
    for (server, connected) in servers.iter().zip(&gauges.connected) {
        if let Some(connected) = connected {
            let value = i64::from(*connected);
            reporter.report(&XDS_CLIENT_CONNECTED, value, &[server], &[]);
        } // coverage: unreachable (servers report health in order, so none is missing below the last)
    }
    for ((authority, cache_state, ty), count) in &gauges.resources {
        let labels = [authority.as_str(), cache_state, type_label(*ty)];
        reporter.report(&XDS_CLIENT_RESOURCES, *count, &labels, &[]);
    }
}

/// The `grpc.xds.resource_type` label of `ty`: its type URL without the
/// `type.googleapis.com/` prefix.
fn type_label(ty: ResourceType) -> &'static str {
    let url = ty.type_url();
    url.strip_prefix("type.googleapis.com/").unwrap_or(url)
}
