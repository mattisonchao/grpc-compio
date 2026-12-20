//! `CsmPlugin`: what a workload says about itself, and the observers and
//! layers that exchange it with peers and label metrics with it.

use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use opentelemetry::KeyValue;
use opentelemetry::metrics::Meter;

use super::labels::CsmLabels;
use super::layers::{CsmClientLayer, CsmServerLayer};
use super::peer::{UNKNOWN, Workload};
use crate::OtelObserver;

/// The environment variable that names the workload's canonical service.
const CANONICAL_SERVICE_ENV: &str = "CSM_CANONICAL_SERVICE_NAME";
/// The environment variable that names the workload.
const WORKLOAD_NAME_ENV: &str = "CSM_WORKLOAD_NAME";
/// The environment variable that names the mesh.
const MESH_ID_ENV: &str = "CSM_MESH_ID";

/// The authority of Traffic Director's global xDS servers: `xds:` targets
/// with it, or with none, are CSM targets.
const TRAFFIC_DIRECTOR_AUTHORITY: &str = "traffic-director-global.xds.googleapis.com";

/// Which channel targets get CSM's labels and header.
type TargetFilter = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Cloud Service Mesh (CSM) observability: labels gRPC metrics with the
/// workloads at both ends of each call, as gRPC's CSM observability
/// plugins do in other languages.
///
/// Each side tells the other about itself in the `x-envoy-peer-metadata`
/// header (a base64 `google.protobuf.Struct`): the client on its request,
/// the server on its response headers, or its trailers for a response that
/// is only a status. The observers then add these labels:
///
/// | Label | Where | Value |
/// |---|---|---|
/// | `csm.workload_canonical_service` | both | this workload's canonical service |
/// | `csm.mesh_id` | both | the mesh this workload is in |
/// | `csm.remote_workload_type` | both | the peer's platform, as its `cloud.platform` (`gcp_kubernetes_engine`, `gcp_compute_engine`, ...), or `unknown` |
/// | `csm.remote_workload_canonical_service` | both | the peer's canonical service |
/// | `csm.remote_workload_project_id`, `csm.remote_workload_location`, `csm.remote_workload_name` | both, GKE and GCE peers | the peer's project, zone or region, and workload |
/// | `csm.remote_workload_cluster_name`, `csm.remote_workload_namespace_name` | both, GKE peers | the peer's cluster and namespace |
/// | `csm.service_name`, `csm.service_namespace_name` | client | the xDS cluster's `com.google.csm.telemetry_labels` metadata |
///
/// on `grpc.client.attempt.duration` and the client attempt size
/// histograms, and on `grpc.server.call.duration` and the server call size
/// histograms (not on the `started` counters). A label whose value isn't
/// known is `unknown`; a peer that sent no header (or one that doesn't
/// decode) is a workload of type `unknown`.
///
/// There is no gRFC for CSM observability. This follows gRPC C++'s CSM
/// observability plugin (`grpc::CsmObservabilityBuilder`): the environment
/// it reads, the header's fields, the labels and the metrics they go on,
/// and which targets get them. As there, a server sends its metadata only
/// to a client that sent its own.
///
/// # Setting it up
///
/// Build one plugin per process (it is `Send` and `Sync`), then on each
/// core give a client channel its observer and layer, and a server its
/// observer and layer:
///
/// ```no_run
/// use grpc_compio::client::Channel;
/// use grpc_compio::server::Server;
/// use grpc_compio_otel::csm::CsmPlugin;
///
/// let csm = CsmPlugin::from_env()
///     .resource_attributes([
///         opentelemetry::KeyValue::new("cloud.platform", "gcp_kubernetes_engine"),
///         opentelemetry::KeyValue::new("cloud.account.id", "my-project"),
///     ])
///     .build();
/// let meter = opentelemetry::global::meter("grpc-compio");
///
/// let target = "xds:///my-service";
/// # let channel: Channel = unimplemented!();
/// let channel = channel
///     .observer(csm.client_observer(&meter, target))
///     .layer(csm.client_layer(target));
/// let server = Server::builder()
///     .observer(csm.server_observer(&meter))
///     .layer(csm.server_layer());
/// ```
///
/// Only channels to CSM targets get the labels and send the header: by
/// default `xds:` targets with no authority or Traffic Director's
/// (`xds://traffic-director-global.xds.googleapis.com/...`); see
/// [`CsmPluginBuilder::target_filter`]. Other channels get a plain
/// [`OtelObserver`] and a layer that does nothing.
#[derive(Clone)]
pub struct CsmPlugin {
    settings: Arc<Settings>,
}

struct Settings {
    workload: Workload,
    /// The header value this workload sends.
    header: String,
    mesh_id: String,
    target_filter: TargetFilter,
}

impl fmt::Debug for CsmPlugin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CsmPlugin")
            .field("workload", &self.settings.workload)
            .field("mesh_id", &self.settings.mesh_id)
            .finish_non_exhaustive()
    }
}

impl CsmPlugin {
    /// A builder with nothing known: every local label `unknown`.
    pub fn builder() -> CsmPluginBuilder {
        CsmPluginBuilder::default()
    }

    /// A builder with what the environment says, as gRPC C++'s CSM plugin
    /// reads it: the canonical service from `CSM_CANONICAL_SERVICE_NAME`,
    /// the workload name from `CSM_WORKLOAD_NAME` and the mesh from
    /// `CSM_MESH_ID`, each `unknown` when unset. The platform, project and
    /// location aren't in the environment: give them with
    /// [`CsmPluginBuilder::resource_attributes`].
    pub fn from_env() -> CsmPluginBuilder {
        CsmPluginBuilder::from_vars(|name| std::env::var(name).ok())
    }

    /// Whether channels to `target` get CSM's labels and header.
    pub fn is_csm_target(&self, target: &str) -> bool {
        (self.settings.target_filter)(target)
    }

    /// The labels this workload's metrics carry for itself, in this
    /// core's form.
    fn labels(&self) -> Rc<CsmLabels> {
        Rc::new(CsmLabels::new(
            &self.settings.workload.canonical_service,
            &self.settings.mesh_id,
        ))
    }

    /// A client observer for a channel to `target` (as
    /// [`OtelObserver::client`]), adding CSM's labels when `target` is a
    /// CSM target. Build one per core.
    pub fn client_observer(&self, meter: &Meter, target: impl Into<String>) -> OtelObserver {
        let target = target.into();
        let csm = self.is_csm_target(&target);
        let observer = OtelObserver::client(meter, target);
        if csm {
            observer.with_csm(self.labels())
        } else {
            observer
        }
    }

    /// A server observer (as [`OtelObserver::new`]) adding CSM's labels.
    /// Build one per core.
    pub fn server_observer(&self, meter: &Meter) -> OtelObserver {
        OtelObserver::new(meter).with_csm(self.labels())
    }

    /// The layer that sends this workload's metadata on each call of a
    /// channel to `target`, when it is a CSM target; otherwise it does
    /// nothing.
    pub fn client_layer(&self, target: &str) -> CsmClientLayer {
        let header = self
            .is_csm_target(target)
            .then(|| self.settings.header.clone());
        CsmClientLayer::new(header)
    }

    /// The layer that sends this workload's metadata with each response of
    /// a server.
    pub fn server_layer(&self) -> CsmServerLayer {
        CsmServerLayer::new(self.settings.header.clone())
    }
}

/// Settings for a [`CsmPlugin`].
#[derive(Clone)]
pub struct CsmPluginBuilder {
    canonical_service: Option<String>,
    workload_name: Option<String>,
    mesh_id: Option<String>,
    resource: Vec<KeyValue>,
    target_filter: TargetFilter,
}

impl Default for CsmPluginBuilder {
    fn default() -> Self {
        CsmPluginBuilder {
            canonical_service: None,
            workload_name: None,
            mesh_id: None,
            resource: Vec::new(),
            target_filter: Arc::new(is_traffic_director_target),
        }
    }
}

impl fmt::Debug for CsmPluginBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CsmPluginBuilder")
            .field("canonical_service", &self.canonical_service)
            .field("workload_name", &self.workload_name)
            .field("mesh_id", &self.mesh_id)
            .field("resource", &self.resource)
            .finish_non_exhaustive()
    }
}

impl CsmPluginBuilder {
    /// [`CsmPlugin::from_env`], reading variables with `var`.
    pub(crate) fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        CsmPluginBuilder {
            canonical_service: var(CANONICAL_SERVICE_ENV),
            workload_name: var(WORKLOAD_NAME_ENV),
            mesh_id: var(MESH_ID_ENV),
            ..Self::default()
        }
    }

    /// The workload's canonical service. Defaults to `unknown`.
    pub fn canonical_service(mut self, name: impl Into<String>) -> Self {
        self.canonical_service = Some(name.into());
        self
    }

    /// The workload's name (a GKE workload, a GCE instance group). Defaults
    /// to `unknown`.
    pub fn workload_name(mut self, name: impl Into<String>) -> Self {
        self.workload_name = Some(name.into());
        self
    }

    /// The mesh the workload is in. Defaults to `unknown`.
    pub fn mesh_id(mut self, id: impl Into<String>) -> Self {
        self.mesh_id = Some(id.into());
        self
    }

    /// The OpenTelemetry resource attributes of the workload, as a GCP
    /// resource detector finds them: `cloud.platform`
    /// (`gcp_kubernetes_engine` or `gcp_compute_engine`; any other is a
    /// workload of type `unknown`), `cloud.account.id` (the project),
    /// `cloud.availability_zone` or else `cloud.region` (the location),
    /// `k8s.cluster.name` and `k8s.namespace.name`. Others are ignored.
    pub fn resource_attributes(mut self, attributes: impl IntoIterator<Item = KeyValue>) -> Self {
        self.resource.extend(attributes);
        self
    }

    /// Which channel targets are CSM targets. Defaults to `xds:` targets
    /// with no authority or Traffic Director's.
    pub fn target_filter(mut self, filter: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.target_filter = Arc::new(filter);
        self
    }

    /// The plugin.
    pub fn build(self) -> CsmPlugin {
        let attribute = |key: &str| -> Option<String> {
            self.resource
                .iter()
                .rev()
                .find(|kv| kv.key.as_str() == key)
                .map(|kv| kv.value.to_string())
        };
        let known = |value: Option<String>| value.unwrap_or_else(|| UNKNOWN.to_owned());
        let workload = Workload {
            // The platform as it is: GKE and GCE add their own fields.
            kind: known(attribute("cloud.platform")),
            canonical_service: known(self.canonical_service.clone()),
            project_id: known(attribute("cloud.account.id")),
            location: known(
                attribute("cloud.availability_zone").or_else(|| attribute("cloud.region")),
            ),
            cluster_name: known(attribute("k8s.cluster.name")),
            namespace_name: known(attribute("k8s.namespace.name")),
            workload_name: known(self.workload_name.clone()),
        };
        CsmPlugin {
            settings: Arc::new(Settings {
                header: workload.encode(),
                workload,
                mesh_id: known(self.mesh_id),
                target_filter: self.target_filter,
            }),
        }
    }
}

/// Whether `target` is an `xds:` target with no authority or Traffic
/// Director's.
fn is_traffic_director_target(target: &str) -> bool {
    let Some(rest) = target.strip_prefix("xds:") else {
        return false;
    };
    match rest.strip_prefix("//") {
        Some(rest) => {
            let authority = rest.split('/').next().unwrap_or_default();
            authority.is_empty() || authority == TRAFFIC_DIRECTOR_AUTHORITY
        }
        // `xds:service`: no authority.
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::csm::peer::{GCE, GKE};

    #[test]
    fn csm_targets_are_xds_with_no_authority_or_traffic_directors() {
        for (target, csm) in [
            ("xds:///svc", true),
            ("xds:svc", true),
            ("xds://traffic-director-global.xds.googleapis.com/svc", true),
            ("xds://other.example.com/svc", false),
            ("dns:///svc", false),
            ("svc:443", false),
        ] {
            assert_eq!(is_traffic_director_target(target), csm, "{target}");
        }
    }

    #[test]
    fn the_environment_names_the_service_workload_and_mesh() {
        let vars: HashMap<&str, &str> = [
            (CANONICAL_SERVICE_ENV, "svc"),
            (WORKLOAD_NAME_ENV, "w"),
            (MESH_ID_ENV, "m1"),
        ]
        .into_iter()
        .collect();
        let builder = CsmPluginBuilder::from_vars(|k| vars.get(k).map(|v| v.to_string()));
        assert_eq!(builder.canonical_service.as_deref(), Some("svc"));
        assert_eq!(builder.workload_name.as_deref(), Some("w"));
        assert_eq!(builder.mesh_id.as_deref(), Some("m1"));
        assert!(format!("{builder:?}").contains("m1"));
        // Nothing set: nothing known.
        let plugin = CsmPluginBuilder::from_vars(|_| None).build();
        assert_eq!(plugin.settings.mesh_id, UNKNOWN);
        assert_eq!(plugin.settings.workload.canonical_service, UNKNOWN);
        // The process's own environment, read the same way.
        let _ = CsmPlugin::from_env().build();
    }

    #[test]
    fn resource_attributes_make_the_workload() {
        let plugin = CsmPlugin::builder()
            .canonical_service("svc")
            .workload_name("w")
            .mesh_id("m")
            .resource_attributes([
                KeyValue::new("cloud.platform", GKE),
                KeyValue::new("cloud.account.id", "p"),
                KeyValue::new("cloud.region", "us-east1"),
                KeyValue::new("k8s.cluster.name", "c"),
                KeyValue::new("k8s.namespace.name", "ns"),
            ])
            .build();
        let w = &plugin.settings.workload;
        assert_eq!(
            (
                w.kind.as_str(),
                w.location.as_str(),
                w.cluster_name.as_str()
            ),
            (GKE, "us-east1", "c")
        );
        assert!(format!("{plugin:?}").contains("\"m\""));
        // A zone wins over the region; another platform is sent as it is.
        let other = CsmPlugin::builder()
            .resource_attributes([
                KeyValue::new("cloud.platform", "aws_ec2"),
                KeyValue::new("cloud.region", "r"),
                KeyValue::new("cloud.availability_zone", "z"),
            ])
            .build();
        let w = &other.settings.workload;
        assert_eq!((w.kind.as_str(), w.location.as_str()), ("aws_ec2", "z"));
        let none = CsmPlugin::builder().build();
        assert_eq!(none.settings.workload.kind, UNKNOWN);
        assert_eq!(w.canonical_service, UNKNOWN);
        assert_eq!(other.settings.mesh_id, UNKNOWN);
        let gce = CsmPlugin::builder()
            .resource_attributes([KeyValue::new("cloud.platform", GCE)])
            .build();
        assert_eq!(gce.settings.workload.kind, GCE);
        // A custom filter.
        let all = CsmPlugin::builder().target_filter(|_| true).build();
        assert!(all.is_csm_target("dns:///x"));
        assert!(!other.is_csm_target("dns:///x"));
    }
}
