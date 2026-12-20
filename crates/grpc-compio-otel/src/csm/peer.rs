//! The workload metadata CSM peers exchange in `x-envoy-peer-metadata`: a
//! base64 `google.protobuf.Struct` of string fields.

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use opentelemetry::{KeyValue, StringValue};
use prost::Message;
use prost_types::value::Kind;
use prost_types::{Struct, Value};

/// The header that carries a workload's metadata to its peer.
pub(crate) const HEADER: &str = "x-envoy-peer-metadata";

/// A label's value when it isn't known.
pub(crate) const UNKNOWN: &str = "unknown";

/// The workload types CSM knows, as `cloud.platform` names them.
pub(crate) const GKE: &str = "gcp_kubernetes_engine";
pub(crate) const GCE: &str = "gcp_compute_engine";

// The fields of the metadata.
const TYPE: &str = "type";
const CANONICAL_SERVICE: &str = "canonical_service";
const PROJECT_ID: &str = "project_id";
const LOCATION: &str = "location";
const CLUSTER_NAME: &str = "cluster_name";
const NAMESPACE_NAME: &str = "namespace_name";
const WORKLOAD_NAME: &str = "workload_name";

// The labels of the remote workload.
pub(crate) const REMOTE_TYPE: &str = "csm.remote_workload_type";
pub(crate) const REMOTE_CANONICAL_SERVICE: &str = "csm.remote_workload_canonical_service";
pub(crate) const REMOTE_PROJECT_ID: &str = "csm.remote_workload_project_id";
pub(crate) const REMOTE_LOCATION: &str = "csm.remote_workload_location";
pub(crate) const REMOTE_CLUSTER_NAME: &str = "csm.remote_workload_cluster_name";
pub(crate) const REMOTE_NAMESPACE_NAME: &str = "csm.remote_workload_namespace_name";
pub(crate) const REMOTE_WORKLOAD_NAME: &str = "csm.remote_workload_name";

/// What a workload says about itself.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Workload {
    /// `gcp_kubernetes_engine`, `gcp_compute_engine`, or another platform.
    pub(crate) kind: String,
    pub(crate) canonical_service: String,
    pub(crate) project_id: String,
    pub(crate) location: String,
    pub(crate) cluster_name: String,
    pub(crate) namespace_name: String,
    pub(crate) workload_name: String,
}

impl Workload {
    /// The fields this workload's type sends, in the order of the labels.
    fn fields(&self) -> Vec<(&'static str, &str)> {
        let mut fields = vec![
            (TYPE, self.kind.as_str()),
            (CANONICAL_SERVICE, self.canonical_service.as_str()),
        ];
        match self.kind.as_str() {
            GKE => fields.extend([
                (PROJECT_ID, self.project_id.as_str()),
                (LOCATION, self.location.as_str()),
                (CLUSTER_NAME, self.cluster_name.as_str()),
                (NAMESPACE_NAME, self.namespace_name.as_str()),
                (WORKLOAD_NAME, self.workload_name.as_str()),
            ]),
            GCE => fields.extend([
                (PROJECT_ID, self.project_id.as_str()),
                (LOCATION, self.location.as_str()),
                (WORKLOAD_NAME, self.workload_name.as_str()),
            ]),
            _ => {}
        }
        fields
    }

    /// The header value: base64 of the serialized `Struct`.
    pub(crate) fn encode(&self) -> String {
        let fields: BTreeMap<String, Value> = self
            .fields()
            .into_iter()
            .map(|(k, v)| {
                let value = Value {
                    kind: Some(Kind::StringValue(v.to_owned())),
                };
                (k.to_owned(), value)
            })
            .collect();
        STANDARD.encode(Struct { fields }.encode_to_vec())
    }
}

/// The labels of the remote workload, from the header it sent, if any:
/// its type and canonical service always, and the fields its type has,
/// each `unknown` when missing. A header that doesn't decode counts as
/// none.
pub(crate) fn remote_labels(header: Option<&[u8]>) -> Vec<KeyValue> {
    let fields = header.and_then(decode).unwrap_or_default();
    let field = |name: &str| -> StringValue {
        match fields.get(name) {
            Some(value) => StringValue::from(value.clone()),
            None => StringValue::from(UNKNOWN),
        }
    };
    let kind = field(TYPE);
    let mut labels = vec![
        KeyValue::new(REMOTE_TYPE, kind.clone()),
        KeyValue::new(REMOTE_CANONICAL_SERVICE, field(CANONICAL_SERVICE)),
    ];
    match kind.as_str() {
        GKE => labels.extend([
            KeyValue::new(REMOTE_PROJECT_ID, field(PROJECT_ID)),
            KeyValue::new(REMOTE_LOCATION, field(LOCATION)),
            KeyValue::new(REMOTE_CLUSTER_NAME, field(CLUSTER_NAME)),
            KeyValue::new(REMOTE_NAMESPACE_NAME, field(NAMESPACE_NAME)),
            KeyValue::new(REMOTE_WORKLOAD_NAME, field(WORKLOAD_NAME)),
        ]),
        GCE => labels.extend([
            KeyValue::new(REMOTE_PROJECT_ID, field(PROJECT_ID)),
            KeyValue::new(REMOTE_LOCATION, field(LOCATION)),
            KeyValue::new(REMOTE_WORKLOAD_NAME, field(WORKLOAD_NAME)),
        ]),
        _ => {}
    }
    labels
}

/// Whether `header` is a peer's metadata: present, and base64 of a
/// `Struct`.
pub(crate) fn is_peer_metadata(header: Option<&[u8]>) -> bool {
    header.is_some_and(|h| !h.is_empty() && decode(h).is_some())
}

/// The string fields of a header value; `None` if it isn't base64 of a
/// `Struct`. Fields that aren't strings are left out.
fn decode(header: &[u8]) -> Option<BTreeMap<String, String>> {
    let bytes = STANDARD.decode(header).ok()?;
    let decoded = Struct::decode(bytes.as_slice()).ok()?;
    let strings = decoded
        .fields
        .into_iter()
        .filter_map(|(k, v)| match v.kind {
            Some(Kind::StringValue(s)) => Some((k, s)),
            _ => None,
        })
        .collect();
    Some(strings)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels_of(labels: &[KeyValue]) -> Vec<(String, String)> {
        labels
            .iter()
            .map(|kv| (kv.key.to_string(), kv.value.to_string()))
            .collect()
    }

    fn gke() -> Workload {
        Workload {
            kind: GKE.into(),
            canonical_service: "svc".into(),
            project_id: "p".into(),
            location: "us-east1-b".into(),
            cluster_name: "c".into(),
            namespace_name: "ns".into(),
            workload_name: "w".into(),
        }
    }

    #[test]
    fn a_gke_workload_round_trips() {
        let header = gke().encode();
        let labels = labels_of(&remote_labels(Some(header.as_bytes())));
        let want: Vec<(String, String)> = [
            (REMOTE_TYPE, GKE),
            (REMOTE_CANONICAL_SERVICE, "svc"),
            (REMOTE_PROJECT_ID, "p"),
            (REMOTE_LOCATION, "us-east1-b"),
            (REMOTE_CLUSTER_NAME, "c"),
            (REMOTE_NAMESPACE_NAME, "ns"),
            (REMOTE_WORKLOAD_NAME, "w"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(labels, want);
    }

    #[test]
    fn a_gce_workload_sends_no_kubernetes_fields() {
        let gce = Workload {
            kind: GCE.into(),
            ..gke()
        };
        let fields = decode(gce.encode().as_bytes()).expect("decodes");
        assert!(!fields.contains_key(CLUSTER_NAME), "{fields:?}");
        assert!(!fields.contains_key(NAMESPACE_NAME), "{fields:?}");
        assert_eq!(fields[WORKLOAD_NAME], "w");
        let labels = labels_of(&remote_labels(Some(gce.encode().as_bytes())));
        assert_eq!(labels.len(), 5, "{labels:?}");
    }

    #[test]
    fn another_platform_sends_only_its_type_and_service() {
        let other = Workload {
            kind: UNKNOWN.into(),
            ..gke()
        };
        let fields = decode(other.encode().as_bytes()).expect("decodes");
        assert_eq!(fields.len(), 2, "{fields:?}");
        let labels = labels_of(&remote_labels(Some(other.encode().as_bytes())));
        assert_eq!(
            labels,
            [
                (REMOTE_TYPE.to_string(), UNKNOWN.to_string()),
                (REMOTE_CANONICAL_SERVICE.to_string(), "svc".to_string()),
            ]
        );
    }

    #[test]
    fn only_a_decodable_header_is_a_peers_metadata() {
        assert!(is_peer_metadata(Some(gke().encode().as_bytes())));
        assert!(!is_peer_metadata(None));
        assert!(!is_peer_metadata(Some(b"")));
        assert!(!is_peer_metadata(Some(b"%%%")));
    }

    #[test]
    fn no_header_or_a_bad_one_is_unknown() {
        let unknown = [
            (REMOTE_TYPE.to_string(), UNKNOWN.to_string()),
            (REMOTE_CANONICAL_SERVICE.to_string(), UNKNOWN.to_string()),
        ];
        assert_eq!(labels_of(&remote_labels(None)), unknown);
        assert_eq!(labels_of(&remote_labels(Some(b"%%% not base64"))), unknown);
        let not_a_struct = STANDARD.encode([0xff, 0xff, 0xff]);
        assert_eq!(
            labels_of(&remote_labels(Some(not_a_struct.as_bytes()))),
            unknown
        );
        // A GKE peer that left fields out: those are unknown.
        let mut fields = BTreeMap::new();
        fields.insert(
            TYPE.to_owned(),
            Value {
                kind: Some(Kind::StringValue(GKE.into())),
            },
        );
        fields.insert(
            PROJECT_ID.to_owned(),
            Value {
                kind: Some(Kind::NumberValue(1.0)),
            },
        );
        let partial = STANDARD.encode(Struct { fields }.encode_to_vec());
        let labels = labels_of(&remote_labels(Some(partial.as_bytes())));
        assert_eq!(labels.len(), 7, "{labels:?}");
        assert!(labels[1..].iter().all(|(_, v)| v == UNKNOWN), "{labels:?}");
    }
}
