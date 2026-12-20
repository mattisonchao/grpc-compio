//! The CSM labels of one core's observer, and of one call.

use std::cell::RefCell;
use std::rc::Rc;

use grpc_compio::metadata::MetadataMap;
use opentelemetry::{KeyValue, StringValue};

use super::peer::{HEADER, UNKNOWN, remote_labels};

/// The label of this workload's canonical service.
const CANONICAL_SERVICE: &str = "csm.workload_canonical_service";
/// The label of this workload's mesh.
const MESH_ID: &str = "csm.mesh_id";

/// The client-only labels, from the xDS cluster's
/// `com.google.csm.telemetry_labels` metadata, as optional labels of the
/// pick.
pub(crate) const SERVICE_NAME: &str = "csm.service_name";
pub(crate) const SERVICE_NAMESPACE_NAME: &str = "csm.service_namespace_name";

/// This workload's labels, for one core's observer.
#[derive(Debug)]
pub(crate) struct CsmLabels {
    local: [KeyValue; 2],
}

impl CsmLabels {
    pub(crate) fn new(canonical_service: &str, mesh_id: &str) -> Self {
        CsmLabels {
            local: [
                KeyValue::new(CANONICAL_SERVICE, canonical_service.to_owned()),
                KeyValue::new(MESH_ID, mesh_id.to_owned()),
            ],
        }
    }
}

/// The CSM labels of one call: this workload's, and those of the peer of
/// the attempt running now.
#[derive(Debug)]
pub(crate) struct CsmCall {
    labels: Rc<CsmLabels>,
    /// The peer's labels, once its metadata arrived.
    remote: RefCell<Option<Vec<KeyValue>>>,
    /// The pick's `csm.service_name` and `csm.service_namespace_name`.
    service: RefCell<[Option<StringValue>; 2]>,
}

impl CsmCall {
    pub(crate) fn new(labels: &Rc<CsmLabels>) -> Self {
        CsmCall {
            labels: labels.clone(),
            remote: RefCell::new(None),
            service: RefCell::default(),
        }
    }

    /// The peer's metadata arrived in `metadata`: its request headers (on
    /// a server), its response headers or Trailers-Only trailers (on a
    /// client). The first block that comes counts; a block without the
    /// header means the peer sent none.
    pub(crate) fn peer(&self, metadata: &MetadataMap) {
        let mut remote = self.remote.borrow_mut();
        if remote.is_none() {
            let header = metadata.get(HEADER).map(|v| v.as_bytes());
            *remote = Some(remote_labels(header));
        }
    }

    /// The pick of the attempt running now set the optional label `key`.
    pub(crate) fn optional_label(&self, key: &str, value: &str) {
        let i = match key {
            SERVICE_NAME => 0,
            SERVICE_NAMESPACE_NAME => 1,
            _ => return,
        };
        // An empty value is unknown, as gRPC C++ records it.
        let value = if value.is_empty() { UNKNOWN } else { value };
        self.service.borrow_mut()[i] = Some(StringValue::from(value.to_owned()));
    }

    /// The attempt ended: the next one may reach another peer, through
    /// another pick.
    pub(crate) fn next_attempt(&self) {
        self.remote.borrow_mut().take();
        *self.service.borrow_mut() = Default::default();
    }

    /// Adds the labels to `attributes`: this workload's, the client-only
    /// service labels when `client`, and the peer's (`unknown` when it
    /// sent nothing).
    pub(crate) fn add_to(&self, attributes: &mut Vec<KeyValue>, client: bool) {
        attributes.extend(self.labels.local.iter().cloned());
        if client {
            let service = self.service.borrow();
            let value = |i: usize| -> StringValue {
                match &service[i] {
                    Some(v) => v.clone(),
                    None => StringValue::from(UNKNOWN),
                }
            };
            attributes.push(KeyValue::new(SERVICE_NAME, value(0)));
            attributes.push(KeyValue::new(SERVICE_NAMESPACE_NAME, value(1)));
        }
        match &*self.remote.borrow() {
            Some(remote) => attributes.extend(remote.iter().cloned()),
            None => attributes.extend(remote_labels(None)),
        }
    }
}
