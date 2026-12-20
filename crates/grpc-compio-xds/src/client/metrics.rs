//! What the xDS client records about itself (gRFC A78): the recorder it was
//! given, and what each driver reports through it.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use grpc_compio::metrics::{
    MetricsRecorder, MetricsScope, XDS_CLIENT_CONNECTED, XDS_CLIENT_RESOURCE_UPDATES_INVALID,
    XDS_CLIENT_RESOURCE_UPDATES_VALID, XDS_CLIENT_RESOURCES, XDS_CLIENT_SERVER_FAILURE,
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

/// What a driver records its metrics with (gRFC A78).
pub(super) struct DriverMetrics {
    pub(super) scope: MetricsScope,
    /// The URI of each server, by index: the `grpc.xds.server` label.
    pub(super) servers: Vec<String>,
    /// The `grpc.xds_client.resources` gauges last recorded, so that a
    /// count that is gone is recorded as 0.
    pub(super) resources: BTreeMap<(String, &'static str, ResourceType), i64>,
}

impl DriverMetrics {
    pub(super) fn connected(&self, server: usize, connected: bool) {
        let labels = [self.servers[server].as_str()];
        self.scope
            .record_gauge(&XDS_CLIENT_CONNECTED, i64::from(connected), &labels, &[]);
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

    /// Records the resource counts that changed since the last call.
    pub(super) fn resources(&mut self, state: &AdsState) {
        if !self.scope.is_enabled() {
            return;
        }
        let now = state.resource_counts();
        for (key, count) in &now {
            if self.resources.get(key) != Some(count) {
                self.record_resources(key, *count);
            }
        }
        for key in self.resources.keys() {
            if !now.contains_key(key) {
                self.record_resources(key, 0);
            }
        }
        self.resources = now;
    }

    fn record_resources(&self, key: &(String, &'static str, ResourceType), count: i64) {
        let (authority, cache_state, ty) = key;
        let labels = [authority.as_str(), cache_state, type_label(*ty)];
        self.scope
            .record_gauge(&XDS_CLIENT_RESOURCES, count, &labels, &[]);
    }
}

/// The `grpc.xds.resource_type` label of `ty`: its type URL without the
/// `type.googleapis.com/` prefix.
fn type_label(ty: ResourceType) -> &'static str {
    let url = ty.type_url();
    url.strip_prefix("type.googleapis.com/").unwrap_or(url)
}
