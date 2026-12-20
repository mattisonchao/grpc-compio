//! CDS: clusters ([gRFC A27]; aggregate and logical DNS clusters from
//! [gRFC A37]'s successor A75; TLS from [gRFC A29]; ring hash from
//! [gRFC A42]; least request from A48; outlier detection from A50; LB policy
//! extensions from A52).
//!
//! [gRFC A27]: https://github.com/grpc/proposal/blob/master/A27-xds-global-load-balancing.md
//! [gRFC A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md
//! [gRFC A37]: https://github.com/grpc/proposal/blob/master/A37-xds-aggregate-and-logical-dns-clusters.md
//! [gRFC A42]: https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use prost::Message;

use super::endpoint::{HealthStatus, host_port};
use super::matcher::StringMatcher;
use super::metadata::{self, Metadata};
use super::{
    DecodeContext, VResult, ValidationError, bail, check_config_source, decode_msg, duration,
    extension_type, type_name,
};
use crate::pb::envoy::config::cluster::v3 as cluster_pb;
use crate::pb::envoy::extensions::load_balancing_policies as lb_pb;
use crate::pb::envoy::extensions::transport_sockets::http_11_proxy::v3 as http_11_pb;
use crate::pb::envoy::extensions::transport_sockets::tls::v3 as tls_pb;

const AGGREGATE_CLUSTER_NAME: &str = "envoy.clusters.aggregate";
const AGGREGATE_CONFIG_TYPE: &str = "envoy.extensions.clusters.aggregate.v3.ClusterConfig";
const UPSTREAM_TLS_TYPE: &str = "envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext";
/// The transport socket that tunnels through an HTTP proxy (gRFC A86).
const HTTP_11_PROXY_TYPE: &str =
    "envoy.extensions.transport_sockets.http_11_proxy.v3.Http11ProxyUpstreamTransport";
const DEFAULT_MAX_REQUESTS: u32 = 1024;
const MAX_RING_SIZE: u64 = 8 * 1024 * 1024;
const DEFAULT_MIN_RING_SIZE: u64 = 1024;
const MAX_LB_POLICY_DEPTH: usize = 16;

/// A validated cluster.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Cluster {
    /// The resource name.
    pub name: String,
    /// How its endpoints are found.
    pub kind: ClusterKind,
    /// The load-balancing policy over its endpoints.
    pub lb_policy: LbPolicy,
    /// The most calls in flight to the cluster at once
    /// (`circuit_breakers`, default priority). Defaults to 1024.
    pub max_concurrent_requests: u32,
    /// Outlier detection, when configured.
    pub outlier_detection: Option<OutlierDetection>,
    /// TLS to the endpoints, when configured.
    pub upstream_tls: Option<UpstreamTls>,
    /// Whether endpoints with a proxy address in their metadata are reached
    /// through that proxy with HTTP CONNECT: the transport socket is an
    /// `Http11ProxyUpstreamTransport` (gRFC A86). Its nested transport
    /// socket gives [`upstream_tls`](Self::upstream_tls).
    pub http_connect: bool,
    /// The cluster's metadata (gRFC A83).
    pub metadata: Metadata,
    /// Whether load reports go to the management server this cluster came
    /// from (`lrs_server` set to `self`).
    pub lrs_to_self: bool,
    /// The ORCA metrics its load reports carry (`lrs_report_endpoint_metrics`,
    /// gRFC A85).
    pub lrs_report_endpoint_metrics: MetricPropagation,
    /// The endpoint health statuses a stateful session may still send
    /// calls to (gRFC A55). Defaults to unknown and healthy.
    pub override_host_status: Vec<HealthStatus>,
    /// The string fields `service_name` and `service_namespace` of the
    /// cluster's `com.google.csm.telemetry_labels` filter metadata, which
    /// Cloud Service Mesh sets: its observability labels calls to the
    /// cluster with them (`csm.service_name`, `csm.service_namespace_name`).
    pub telemetry_labels: BTreeMap<String, String>,
}

/// The ORCA metrics a cluster's load reports carry: its
/// `lrs_report_endpoint_metrics` (gRFC A85), as C++ reads it:
/// `cpu_utilization`, `mem_utilization`, `application_utilization`,
/// `named_metrics.*` and `named_metrics.<key>`; other names are ignored.
/// Nothing is propagated when the field is empty.
///
/// With `GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION=false` the field isn't
/// read and every named metric is reported under its own name, as before
/// A85 (gRFC A64).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricPropagation {
    cpu: bool,
    mem: bool,
    application: bool,
    named_all: bool,
    named: BTreeSet<String>,
    legacy: bool,
}

impl MetricPropagation {
    /// Whether `cpu_utilization` is reported.
    pub fn cpu_utilization(&self) -> bool {
        self.cpu
    }

    /// Whether `mem_utilization` is reported.
    pub fn mem_utilization(&self) -> bool {
        self.mem
    }

    /// Whether `application_utilization` is reported.
    pub fn application_utilization(&self) -> bool {
        self.application
    }

    /// The name load reports give ORCA's named metric `key`
    /// (`named_metrics.<key>`), or `None` when it isn't reported.
    pub fn named_metric(&self, key: &str) -> Option<String> {
        if self.legacy {
            return Some(key.to_owned());
        }
        (self.named_all || self.named.contains(key)).then(|| format!("named_metrics.{key}"))
    }

    /// A64's propagation, for the revert switch.
    pub(crate) fn legacy() -> Self {
        MetricPropagation {
            legacy: true,
            ..Default::default()
        }
    }

    pub(crate) fn parse(names: &[String]) -> Self {
        let mut p = MetricPropagation::default();
        for name in names {
            match name.as_str() {
                "cpu_utilization" => p.cpu = true,
                "mem_utilization" => p.mem = true,
                "application_utilization" => p.application = true,
                "named_metrics.*" => p.named_all = true,
                other => {
                    if let Some(key) = other.strip_prefix("named_metrics.") {
                        p.named.insert(key.to_owned());
                    }
                }
            }
        }
        p
    }

    /// The JSON form in `xds_cluster_impl_experimental`'s config.
    pub(crate) fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "cpuUtilization": self.cpu,
            "memUtilization": self.mem,
            "applicationUtilization": self.application,
            "namedMetricsAll": self.named_all,
            "namedMetrics": self.named,
            "legacy": self.legacy,
        })
    }

    /// Back from [`to_json`](Self::to_json); `None` when malformed.
    pub(crate) fn from_json(v: &serde_json::Value) -> Option<Self> {
        if !v.is_object() {
            return None;
        }
        let flag = |k: &str| v.get(k).map_or(Some(false), serde_json::Value::as_bool);
        let named = match v.get("namedMetrics") {
            None => BTreeSet::new(),
            Some(list) => list
                .as_array()?
                .iter()
                .map(|s| s.as_str().map(str::to_owned))
                .collect::<Option<_>>()?,
        };
        Some(MetricPropagation {
            cpu: flag("cpuUtilization")?,
            mem: flag("memUtilization")?,
            application: flag("applicationUtilization")?,
            named_all: flag("namedMetricsAll")?,
            named,
            legacy: flag("legacy")?,
        })
    }
}

/// How a cluster's endpoints are found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClusterKind {
    /// From EDS.
    Eds {
        /// The EDS resource name, when it differs from the cluster's.
        service_name: Option<String>,
    },
    /// From DNS, for one host name.
    LogicalDns {
        /// The host name.
        host: String,
        /// The port.
        port: u16,
    },
    /// The union of other clusters, in priority order.
    Aggregate {
        /// The clusters. Never empty.
        clusters: Vec<String>,
    },
}

/// A load-balancing policy, as configured for a cluster.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum LbPolicy {
    /// Round robin.
    RoundRobin,
    /// Pick first.
    PickFirst {
        /// Whether the address list is shuffled.
        shuffle_address_list: bool,
    },
    /// Ring hash.
    RingHash {
        /// The smallest ring.
        min_ring_size: u64,
        /// The largest ring.
        max_ring_size: u64,
    },
    /// Least request.
    LeastRequest {
        /// How many endpoints are compared per pick. At least 2.
        choice_count: u32,
    },
    /// Weighted round robin from backend load reports.
    WeightedRoundRobin(WeightedRoundRobinConfig),
    /// Locality weights first, then the child policy within a locality.
    WrrLocality(Box<LbPolicy>),
}

/// The settings of [`LbPolicy::WeightedRoundRobin`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WeightedRoundRobinConfig {
    /// Whether loads come from out-of-band reports.
    pub enable_oob_load_report: bool,
    /// How often out-of-band reports are asked for.
    pub oob_reporting_period: Duration,
    /// How long a new weight is ignored.
    pub blackout_period: Duration,
    /// How long a weight lasts without a report.
    pub weight_expiration_period: Duration,
    /// How often weights are recomputed.
    pub weight_update_period: Duration,
    /// The penalty for errors per query.
    pub error_utilization_penalty: f32,
    /// The load report metrics whose largest is an endpoint's utilization
    /// (gRFC A114), as `mem_utilization` or `named_metrics.foo`; empty for
    /// the default. Used only with `GRPC_EXPERIMENTAL_WRR_CUSTOM_METRICS`.
    pub metric_names_for_computing_utilization: Vec<String>,
}

/// Outlier detection settings ([gRFC A50]). Percentages are 0–100.
///
/// [gRFC A50]: https://github.com/grpc/proposal/blob/master/A50-xds-outlier-detection.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OutlierDetection {
    /// How often ejection runs.
    pub interval: Duration,
    /// The base ejection time.
    pub base_ejection_time: Duration,
    /// The longest ejection.
    pub max_ejection_time: Duration,
    /// The most endpoints ejected at once.
    pub max_ejection_percent: u32,
    /// Ejection by success rate, when enabled.
    pub success_rate: Option<SuccessRateEjection>,
    /// Ejection by failure percentage, when enabled.
    pub failure_percentage: Option<FailurePercentageEjection>,
}

/// Success-rate ejection settings.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SuccessRateEjection {
    /// The deviation factor, in thousandths.
    pub stdev_factor: u32,
    /// The chance an outlier is ejected.
    pub enforcement_percentage: u32,
    /// Endpoints needed with enough calls.
    pub minimum_hosts: u32,
    /// Calls needed per endpoint.
    pub request_volume: u32,
}

/// Failure-percentage ejection settings.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FailurePercentageEjection {
    /// The failure percentage that ejects.
    pub threshold: u32,
    /// The chance an outlier is ejected.
    pub enforcement_percentage: u32,
    /// Endpoints needed with enough calls.
    pub minimum_hosts: u32,
    /// Calls needed per endpoint.
    pub request_volume: u32,
}

/// TLS to a cluster's endpoints ([gRFC A29]).
///
/// [gRFC A29]: https://github.com/grpc/proposal/blob/master/A29-xds-tls-security.md
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UpstreamTls {
    /// Where the trusted roots come from.
    pub roots: RootCerts,
    /// The client certificate, for mutual TLS.
    pub identity: Option<CertificateProviderInstance>,
    /// The server's certificate must have a SAN that matches one of these;
    /// empty means any.
    pub san_matchers: Vec<StringMatcher>,
    /// The SNI to send, if not empty ([gRFC A101]); at most 255 characters.
    ///
    /// [gRFC A101]: https://github.com/grpc/proposal/blob/master/A101-SNI-setting-and-SNI-SAN-validation.md
    pub sni: String,
    /// Sends the endpoint's hostname (from EDS, or the LOGICAL_DNS name),
    /// without its port, as SNI when it has one, before [`sni`](Self::sni)
    /// ([gRFC A101]).
    ///
    /// [gRFC A101]: https://github.com/grpc/proposal/blob/master/A101-SNI-setting-and-SNI-SAN-validation.md
    pub auto_host_sni: bool,
    /// Checks the server's certificate for a DNS SAN matching the SNI sent,
    /// instead of [`san_matchers`](Self::san_matchers), when an SNI was sent
    /// ([gRFC A101]).
    ///
    /// [gRFC A101]: https://github.com/grpc/proposal/blob/master/A101-SNI-setting-and-SNI-SAN-validation.md
    pub auto_sni_san_validation: bool,
}

/// Where trusted root certificates come from.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RootCerts {
    /// A certificate provider instance of the bootstrap.
    Provider(CertificateProviderInstance),
    /// The system's roots.
    System,
}

/// A certificate provider instance and certificate name.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CertificateProviderInstance {
    /// The instance, as named in the bootstrap's `certificate_providers`.
    pub instance_name: String,
    /// The certificate within it.
    pub certificate_name: String,
}

pub(crate) fn decode(bytes: &[u8], ctx: &DecodeContext) -> VResult<(String, VResult<Cluster>)> {
    let c: cluster_pb::Cluster = decode_msg(bytes, "Cluster")?;
    let name = c.name.clone();
    Ok((name, validate(c, ctx)))
}

fn validate(c: cluster_pb::Cluster, ctx: &DecodeContext) -> VResult<Cluster> {
    let kind = validate_kind(&c)?;
    let lb_policy = validate_lb_policy(&c).map_err(|e| e.at("lb_policy"))?;

    let mut max_concurrent_requests = DEFAULT_MAX_REQUESTS;
    if let Some(cb) = &c.circuit_breakers {
        for t in &cb.thresholds {
            if t.priority == crate::pb::envoy::config::core::v3::RoutingPriority::Default as i32 {
                max_concurrent_requests = t.max_requests.unwrap_or(DEFAULT_MAX_REQUESTS);
                break;
            }
        }
    }

    let outlier_detection = c
        .outlier_detection
        .as_ref()
        .map(validate_outlier_detection)
        .transpose()
        .map_err(|e| e.at("outlier_detection"))?;

    let (upstream_tls, http_connect) = match &c.transport_socket {
        Some(ts) => transport_socket(ts, ctx).map_err(|e| e.at("transport_socket"))?,
        None => (None, false),
    };
    let metadata =
        metadata::parse(c.metadata.as_ref(), &ctx.experiments).map_err(|e| e.at("metadata"))?;

    let lrs_to_self = match &c.lrs_server {
        None => false,
        Some(cs) => {
            use crate::pb::envoy::config::core::v3::config_source::ConfigSourceSpecifier;
            match cs.config_source_specifier {
                Some(ConfigSourceSpecifier::Self_(_)) => true,
                _ => bail!("lrs_server: only self is supported"),
            }
        }
    };

    let lrs_report_endpoint_metrics = match ctx.experiments.orca_lrs_propagation {
        true => MetricPropagation::parse(&c.lrs_report_endpoint_metrics),
        false => MetricPropagation::legacy(),
    };
    let override_host_status = override_host_status(&c)?;
    let telemetry_labels = telemetry_labels(&c);
    Ok(Cluster {
        name: c.name,
        kind,
        lb_policy,
        max_concurrent_requests,
        outlier_detection,
        upstream_tls,
        http_connect,
        metadata,
        lrs_to_self,
        lrs_report_endpoint_metrics,
        override_host_status,
        telemetry_labels,
    })
}

/// The filter metadata Cloud Service Mesh labels a cluster's calls with.
const TELEMETRY_LABELS: &str = "com.google.csm.telemetry_labels";

/// The `service_name` and `service_namespace` strings of the cluster's
/// `com.google.csm.telemetry_labels` metadata; other fields and kinds are
/// left out.
fn telemetry_labels(c: &cluster_pb::Cluster) -> BTreeMap<String, String> {
    use prost_types::value::Kind;
    let Some(labels) = c
        .metadata
        .as_ref()
        .and_then(|m| m.filter_metadata.get(TELEMETRY_LABELS))
    else {
        return BTreeMap::new();
    };
    labels
        .fields
        .iter()
        .filter(|(k, _)| matches!(k.as_str(), "service_name" | "service_namespace"))
        .filter_map(|(k, v)| match &v.kind {
            Some(Kind::StringValue(s)) => Some((k.clone(), s.clone())),
            _ => None,
        })
        .collect()
}

fn override_host_status(c: &cluster_pb::Cluster) -> VResult<Vec<HealthStatus>> {
    use crate::pb::envoy::config::core::v3::HealthStatus as H;
    let Some(set) = c
        .common_lb_config
        .as_ref()
        .and_then(|l| l.override_host_status.as_ref())
    else {
        return Ok(vec![HealthStatus::Unknown, HealthStatus::Healthy]);
    };
    let mut out = Vec::new();
    for s in &set.statuses {
        let h = match H::try_from(*s) {
            Ok(H::Unknown) => HealthStatus::Unknown,
            Ok(H::Healthy) => HealthStatus::Healthy,
            Ok(H::Draining) => HealthStatus::Draining,
            // Other statuses never take calls from a session.
            Ok(_) => continue,
            Err(_) => bail!("override_host_status: unknown health status {s}"),
        };
        if !out.contains(&h) {
            out.push(h);
        }
    }
    Ok(out)
}

fn validate_kind(c: &cluster_pb::Cluster) -> VResult<ClusterKind> {
    use cluster_pb::cluster::{ClusterDiscoveryType, DiscoveryType};
    match &c.cluster_discovery_type {
        Some(ClusterDiscoveryType::Type(t)) => match DiscoveryType::try_from(*t) {
            Ok(DiscoveryType::Eds) => {
                let eds = c
                    .eds_cluster_config
                    .as_ref()
                    .ok_or_else(|| ValidationError::new("EDS cluster has no eds_cluster_config"))?;
                check_config_source(eds.eds_config.as_ref()).map_err(|e| e.at("eds_config"))?;
                let service_name = (!eds.service_name.is_empty()).then(|| eds.service_name.clone());
                if service_name.is_none() && c.name.starts_with("xdstp:") {
                    bail!("an xdstp: EDS cluster needs a service_name");
                }
                Ok(ClusterKind::Eds { service_name })
            }
            Ok(DiscoveryType::LogicalDns) => {
                let la = c.load_assignment.as_ref().ok_or_else(|| {
                    ValidationError::new("LOGICAL_DNS cluster has no load_assignment")
                })?;
                let [locality] = la.endpoints.as_slice() else {
                    bail!("LOGICAL_DNS cluster needs exactly one locality");
                };
                let [ep] = locality.lb_endpoints.as_slice() else {
                    bail!("LOGICAL_DNS cluster needs exactly one endpoint");
                };
                use crate::pb::envoy::config::endpoint::v3::lb_endpoint::HostIdentifier;
                let addr = match &ep.host_identifier {
                    Some(HostIdentifier::Endpoint(e)) => e.address.as_ref(),
                    _ => bail!("LOGICAL_DNS endpoint has no address"),
                };
                let (host, port) = host_port(addr).map_err(|e| e.at("LOGICAL_DNS endpoint"))?;
                if host.is_empty() {
                    bail!("LOGICAL_DNS endpoint has an empty host");
                }
                Ok(ClusterKind::LogicalDns { host, port })
            }
            Ok(other) => bail!("unsupported cluster type {other:?}"),
            Err(_) => bail!("unknown cluster type {t}"),
        },
        Some(ClusterDiscoveryType::ClusterType(ct)) => {
            if ct.name != AGGREGATE_CLUSTER_NAME {
                bail!("unsupported custom cluster type {:?}", ct.name);
            }
            let any = ct
                .typed_config
                .as_ref()
                .ok_or_else(|| ValidationError::new("aggregate cluster has no typed_config"))?;
            let (tn, bytes) = extension_type(any)?;
            let Some(bytes) = bytes.filter(|_| tn == AGGREGATE_CONFIG_TYPE) else {
                bail!("aggregate cluster config has type {tn:?}");
            };
            let cfg: crate::pb::envoy::extensions::clusters::aggregate::v3::ClusterConfig =
                decode_msg(bytes, "aggregate ClusterConfig")?;
            if cfg.clusters.is_empty() {
                bail!("aggregate cluster lists no clusters");
            }
            Ok(ClusterKind::Aggregate {
                clusters: cfg.clusters,
            })
        }
        // The default type is STATIC, which gRPC does not support.
        None => bail!("unsupported cluster type Static"),
    }
}

fn validate_lb_policy(c: &cluster_pb::Cluster) -> VResult<LbPolicy> {
    use cluster_pb::cluster::LbPolicy as Legacy;
    if let Some(policy) = &c.load_balancing_policy {
        return from_policy_list(policy, 0);
    }
    match Legacy::try_from(c.lb_policy) {
        Ok(Legacy::RoundRobin) => Ok(LbPolicy::WrrLocality(Box::new(LbPolicy::RoundRobin))),
        Ok(Legacy::RingHash) => {
            use cluster_pb::cluster::LbConfig;
            let (min, max) = match &c.lb_config {
                Some(LbConfig::RingHashLbConfig(rh)) => {
                    use cluster_pb::cluster::ring_hash_lb_config::HashFunction;
                    if HashFunction::try_from(rh.hash_function) != Ok(HashFunction::XxHash) {
                        bail!("ring hash: only XX_HASH is supported");
                    }
                    (rh.minimum_ring_size, rh.maximum_ring_size)
                }
                _ => (None, None),
            };
            ring_hash(min, max)
        }
        Ok(Legacy::LeastRequest) => {
            use cluster_pb::cluster::LbConfig;
            let choice_count = match &c.lb_config {
                Some(LbConfig::LeastRequestLbConfig(lr)) => lr.choice_count,
                _ => None,
            };
            Ok(LbPolicy::WrrLocality(Box::new(least_request(
                choice_count,
            )?)))
        }
        Ok(other) => bail!("unsupported lb_policy {other:?}"),
        Err(_) => bail!("unknown lb_policy {}", c.lb_policy),
    }
}

fn ring_hash(min: Option<u64>, max: Option<u64>) -> VResult<LbPolicy> {
    let min_ring_size = min.unwrap_or(DEFAULT_MIN_RING_SIZE);
    let max_ring_size = max.unwrap_or(MAX_RING_SIZE);
    if min_ring_size == 0 || min_ring_size > MAX_RING_SIZE || max_ring_size > MAX_RING_SIZE {
        bail!("ring hash: ring sizes must be in 1..={MAX_RING_SIZE}");
    }
    if min_ring_size > max_ring_size {
        bail!("ring hash: minimum_ring_size {min_ring_size} > maximum_ring_size {max_ring_size}");
    }
    Ok(LbPolicy::RingHash {
        min_ring_size,
        max_ring_size,
    })
}

fn least_request(choice_count: Option<u32>) -> VResult<LbPolicy> {
    let choice_count = choice_count.unwrap_or(2);
    if choice_count < 2 {
        bail!("least request: choice_count must be at least 2");
    }
    Ok(LbPolicy::LeastRequest { choice_count })
}

/// The first supported policy of a `LoadBalancingPolicy` list ([gRFC A52]).
///
/// [gRFC A52]: https://github.com/grpc/proposal/blob/master/A52-xds-custom-lb-policies.md
fn from_policy_list(list: &cluster_pb::LoadBalancingPolicy, depth: usize) -> VResult<LbPolicy> {
    if depth >= MAX_LB_POLICY_DEPTH {
        bail!("load_balancing_policy nests more than {MAX_LB_POLICY_DEPTH} deep");
    }
    for (i, p) in list.policies.iter().enumerate() {
        let any = p
            .typed_extension_config
            .as_ref()
            .and_then(|e| e.typed_config.as_ref())
            .ok_or_else(|| ValidationError::new(format!("policies[{i}] has no typed_config")))?;
        let (tn, bytes) = extension_type(any)?;
        let Some(bytes) = bytes else {
            // Custom policies in a TypedStruct are not supported here.
            continue;
        };
        let at = |e: ValidationError| e.at(format!("policies[{i}] {tn}"));
        let policy = match tn.as_str() {
            "envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin" => {
                LbPolicy::RoundRobin
            }
            "envoy.extensions.load_balancing_policies.pick_first.v3.PickFirst" => {
                let pf: lb_pb::pick_first::v3::PickFirst =
                    decode_msg(bytes, "PickFirst").map_err(at)?;
                LbPolicy::PickFirst {
                    shuffle_address_list: pf.shuffle_address_list,
                }
            }
            "envoy.extensions.load_balancing_policies.ring_hash.v3.RingHash" => {
                let rh: lb_pb::ring_hash::v3::RingHash =
                    decode_msg(bytes, "RingHash").map_err(at)?;
                use lb_pb::ring_hash::v3::ring_hash::HashFunction;
                match HashFunction::try_from(rh.hash_function) {
                    Ok(HashFunction::DefaultHash) | Ok(HashFunction::XxHash) => {}
                    _ => return Err(at(ValidationError::new("only XX_HASH is supported"))),
                }
                ring_hash(rh.minimum_ring_size, rh.maximum_ring_size).map_err(at)?
            }
            "envoy.extensions.load_balancing_policies.least_request.v3.LeastRequest" => {
                let lr: lb_pb::least_request::v3::LeastRequest =
                    decode_msg(bytes, "LeastRequest").map_err(at)?;
                least_request(lr.choice_count).map_err(at)?
            }
            "envoy.extensions.load_balancing_policies.client_side_weighted_round_robin.v3.ClientSideWeightedRoundRobin" =>
            {
                let w: lb_pb::client_side_weighted_round_robin::v3::ClientSideWeightedRoundRobin =
                    decode_msg(bytes, "ClientSideWeightedRoundRobin").map_err(at)?;
                weighted_round_robin(&w).map_err(at)?
            }
            "envoy.extensions.load_balancing_policies.wrr_locality.v3.WrrLocality" => {
                let w: lb_pb::wrr_locality::v3::WrrLocality =
                    decode_msg(bytes, "WrrLocality").map_err(at)?;
                let child = w
                    .endpoint_picking_policy
                    .as_ref()
                    .ok_or_else(|| at(ValidationError::new("no endpoint_picking_policy")))?;
                LbPolicy::WrrLocality(Box::new(from_policy_list(child, depth + 1).map_err(at)?))
            }
            _ => continue,
        };
        return Ok(policy);
    }
    bail!("no supported policy in load_balancing_policy")
}

fn weighted_round_robin(
    w: &lb_pb::client_side_weighted_round_robin::v3::ClientSideWeightedRoundRobin,
) -> VResult<LbPolicy> {
    let d = |v: &Option<prost_types::Duration>, default: Duration, field: &str| {
        v.as_ref()
            .map(duration)
            .transpose()
            .map(|d| d.unwrap_or(default))
            .map_err(|e| e.at(field))
    };
    let error_utilization_penalty = w.error_utilization_penalty.unwrap_or(1.0);
    if error_utilization_penalty.is_nan() || error_utilization_penalty < 0.0 {
        bail!("error_utilization_penalty must not be negative");
    }
    Ok(LbPolicy::WeightedRoundRobin(WeightedRoundRobinConfig {
        enable_oob_load_report: w.enable_oob_load_report.unwrap_or(false),
        metric_names_for_computing_utilization: w.metric_names_for_computing_utilization.clone(),
        oob_reporting_period: d(
            &w.oob_reporting_period,
            Duration::from_secs(10),
            "oob_reporting_period",
        )?,
        blackout_period: d(
            &w.blackout_period,
            Duration::from_secs(10),
            "blackout_period",
        )?,
        weight_expiration_period: d(
            &w.weight_expiration_period,
            Duration::from_secs(180),
            "weight_expiration_period",
        )?,
        weight_update_period: d(
            &w.weight_update_period,
            Duration::from_secs(1),
            "weight_update_period",
        )?
        .max(Duration::from_millis(100)),
        error_utilization_penalty,
    }))
}

fn validate_outlier_detection(o: &cluster_pb::OutlierDetection) -> VResult<OutlierDetection> {
    let d = |v: &Option<prost_types::Duration>, default: u64, field: &str| {
        v.as_ref()
            .map(duration)
            .transpose()
            .map(|d| d.unwrap_or(Duration::from_secs(default)))
            .map_err(|e| e.at(field))
    };
    let pct = |v: Option<u32>, default: u32, field: &str| -> VResult<u32> {
        let v = v.unwrap_or(default);
        if v > 100 {
            bail!("{field} {v} is over 100");
        }
        Ok(v)
    };
    let interval = d(&o.interval, 10, "interval")?;
    let base_ejection_time = d(&o.base_ejection_time, 30, "base_ejection_time")?;
    let max_ejection_time =
        d(&o.max_ejection_time, 300, "max_ejection_time")?.max(base_ejection_time);
    let max_ejection_percent = pct(o.max_ejection_percent, 10, "max_ejection_percent")?;

    let sr_enforcement = pct(o.enforcing_success_rate, 100, "enforcing_success_rate")?;
    let success_rate = (sr_enforcement > 0).then_some(SuccessRateEjection {
        stdev_factor: o.success_rate_stdev_factor.unwrap_or(1900),
        enforcement_percentage: sr_enforcement,
        minimum_hosts: o.success_rate_minimum_hosts.unwrap_or(5),
        request_volume: o.success_rate_request_volume.unwrap_or(100),
    });
    let fp_enforcement = pct(
        o.enforcing_failure_percentage,
        0,
        "enforcing_failure_percentage",
    )?;
    let threshold = pct(
        o.failure_percentage_threshold,
        85,
        "failure_percentage_threshold",
    )?;
    let failure_percentage = (fp_enforcement > 0).then_some(FailurePercentageEjection {
        threshold,
        enforcement_percentage: fp_enforcement,
        minimum_hosts: o.failure_percentage_minimum_hosts.unwrap_or(5),
        request_volume: o.failure_percentage_request_volume.unwrap_or(50),
    });
    Ok(OutlierDetection {
        interval,
        base_ejection_time,
        max_ejection_time,
        max_ejection_percent,
        success_rate,
        failure_percentage,
    })
}

/// The cluster's transport socket: an `UpstreamTlsContext`, or one in an
/// `Http11ProxyUpstreamTransport` (gRFC A86), which also turns on HTTP
/// CONNECT. The wrapper's own transport socket may be unset (plaintext) or
/// an `UpstreamTlsContext`, nothing else.
fn transport_socket(
    ts: &crate::pb::envoy::config::core::v3::TransportSocket,
    ctx: &DecodeContext,
) -> VResult<(Option<UpstreamTls>, bool)> {
    use crate::pb::envoy::config::core::v3::transport_socket::ConfigType;
    if let Some(ConfigType::TypedConfig(any)) = &ts.config_type
        && type_name(&any.type_url) == HTTP_11_PROXY_TYPE
        // Behind GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT, as in C++; without it
        // the wrapper is an unsupported transport socket.
        && ctx.experiments.http_connect
    {
        let wrapper: http_11_pb::Http11ProxyUpstreamTransport =
            decode_msg(&any.value, "Http11ProxyUpstreamTransport")?;
        let tls = match &wrapper.transport_socket {
            Some(inner) => {
                validate_transport_socket(inner, ctx).map_err(|e| e.at("transport_socket"))?
            }
            None => None,
        };
        return Ok((tls, true));
    }
    Ok((validate_transport_socket(ts, ctx)?, false))
}

fn validate_transport_socket(
    ts: &crate::pb::envoy::config::core::v3::TransportSocket,
    ctx: &DecodeContext,
) -> VResult<Option<UpstreamTls>> {
    use crate::pb::envoy::config::core::v3::transport_socket::ConfigType;
    let any = match &ts.config_type {
        Some(ConfigType::TypedConfig(any)) => any,
        None => bail!("no typed_config"),
    };
    let (tn, bytes) = extension_type(any)?;
    let Some(bytes) = bytes.filter(|_| tn == UPSTREAM_TLS_TYPE) else {
        bail!("unsupported transport socket {tn:?}");
    };
    let tls = tls_pb::UpstreamTlsContext::decode(bytes)
        .map_err(|e| ValidationError::new(format!("cannot decode UpstreamTlsContext: {e}")))?;
    let common = tls
        .common_tls_context
        .as_ref()
        .ok_or_else(|| ValidationError::new("UpstreamTlsContext has no common_tls_context"))?;
    if !common.tls_certificates.is_empty() || !common.tls_certificate_sds_secret_configs.is_empty()
    {
        bail!("tls_certificates and SDS are not supported");
    }
    if common.tls_params.is_some() {
        bail!("tls_params is not supported");
    }
    if common.custom_handshaker.is_some() {
        bail!("custom_handshaker is not supported");
    }

    let check_instance = |name: &str, cert: &str| -> VResult<CertificateProviderInstance> {
        if !ctx.certificate_providers.contains(name) {
            bail!("certificate provider instance {name:?} is not in the bootstrap");
        }
        Ok(CertificateProviderInstance {
            instance_name: name.to_owned(),
            certificate_name: cert.to_owned(),
        })
    };

    let identity = if let Some(i) = &common.tls_certificate_provider_instance {
        Some(check_instance(&i.instance_name, &i.certificate_name)?)
    } else if let Some(i) = &common.tls_certificate_certificate_provider_instance {
        Some(check_instance(&i.instance_name, &i.certificate_name)?)
    } else {
        None
    };

    use tls_pb::common_tls_context::ValidationContextType;
    let (vc, legacy_instance) = match &common.validation_context_type {
        Some(ValidationContextType::ValidationContext(vc)) => (Some(vc), None),
        Some(ValidationContextType::CombinedValidationContext(c)) => (
            c.default_validation_context.as_ref(),
            c.validation_context_certificate_provider_instance.as_ref(),
        ),
        Some(ValidationContextType::ValidationContextCertificateProviderInstance(i)) => {
            (None, Some(i))
        }
        Some(_) => bail!("unsupported validation_context_type"),
        None => bail!("no validation context: the roots are required"),
    };
    let mut roots = None;
    let mut san_matchers = Vec::new();
    if let Some(vc) = vc {
        if !vc.verify_certificate_spki.is_empty() || !vc.verify_certificate_hash.is_empty() {
            bail!("certificate pinning is not supported");
        }
        if vc.require_signed_certificate_timestamp == Some(true) {
            bail!("require_signed_certificate_timestamp is not supported");
        }
        if vc.crl.is_some() {
            bail!("crl is not supported");
        }
        if let Some(i) = &vc.ca_certificate_provider_instance {
            roots = Some(RootCerts::Provider(check_instance(
                &i.instance_name,
                &i.certificate_name,
            )?));
        } else if vc.system_root_certs.is_some() {
            roots = Some(RootCerts::System);
        }
        for (i, m) in vc.match_subject_alt_names.iter().enumerate() {
            san_matchers.push(
                StringMatcher::from_pb(m)
                    .map_err(|e| e.at(format!("match_subject_alt_names[{i}]")))?,
            );
        }
    }
    if roots.is_none()
        && let Some(i) = legacy_instance
    {
        roots = Some(RootCerts::Provider(check_instance(
            &i.instance_name,
            &i.certificate_name,
        )?));
    }
    let roots = roots.ok_or_else(|| ValidationError::new("no root certificate provider"))?;
    // gRFC A101, unless GRPC_EXPERIMENTAL_XDS_SNI is false (as in C++).
    let (sni, auto_host_sni, auto_sni_san_validation) = if !ctx.experiments.xds_sni {
        (String::new(), false, false)
    } else {
        if tls.sni.len() > 255 {
            bail!("sni must be at most 255 characters");
        }
        (tls.sni, tls.auto_host_sni, tls.auto_sni_san_validation)
    };
    Ok(Some(UpstreamTls {
        roots,
        identity,
        san_matchers,
        sni,
        auto_host_sni,
        auto_sni_san_validation,
    }))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::pb::envoy::config::core::v3 as core_pb;
    use crate::pb::envoy::r#type::matcher::v3 as matcher_pb;
    use crate::resource::endpoint::tests::{cla, lb_endpoint, locality};
    use crate::resource::testutil::{any, dur};
    use cluster_pb::cluster::{ClusterDiscoveryType, DiscoveryType};

    pub(crate) fn eds_cluster(name: &str, service: &str) -> cluster_pb::Cluster {
        cluster_pb::Cluster {
            name: name.into(),
            cluster_discovery_type: Some(ClusterDiscoveryType::Type(DiscoveryType::Eds as i32)),
            eds_cluster_config: Some(cluster_pb::cluster::EdsClusterConfig {
                eds_config: Some(crate::resource::listener::tests::ads()),
                service_name: service.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn ctx() -> DecodeContext {
        DecodeContext {
            certificate_providers: ["roots".to_owned(), "id".to_owned()].into(),
            trusted_xds_server: false,
            experiments: crate::resource::experiments::Experiments::all(),
            allowed_grpc_services: Default::default(),
        }
    }

    fn check(c: cluster_pb::Cluster) -> VResult<Cluster> {
        let bytes = c.encode_to_vec();
        let (name, r) = decode(&bytes, &ctx()).unwrap();
        assert_eq!(name, c.name);
        r
    }

    fn check_err(c: cluster_pb::Cluster, want: &str) {
        let err = check(c).unwrap_err();
        assert!(err.message().contains(want), "got {err}, want {want:?}");
    }

    #[test]
    fn eds_cluster_defaults() {
        let c = check(eds_cluster("c", "")).unwrap();
        assert_eq!(c.kind, ClusterKind::Eds { service_name: None });
        assert_eq!(
            c.lb_policy,
            LbPolicy::WrrLocality(Box::new(LbPolicy::RoundRobin))
        );
        assert_eq!(c.max_concurrent_requests, 1024);
        assert_eq!(c.outlier_detection, None);
        assert_eq!(c.upstream_tls, None);
        assert!(!c.lrs_to_self);

        let c = check(eds_cluster("c", "svc")).unwrap();
        assert_eq!(
            c.kind,
            ClusterKind::Eds {
                service_name: Some("svc".into())
            }
        );
    }

    #[test]
    fn csm_telemetry_labels_come_from_the_filter_metadata() {
        use prost_types::value::Kind;
        let string = |s: &str| prost_types::Value {
            kind: Some(Kind::StringValue(s.to_owned())),
        };
        let mut c = eds_cluster("c", "");
        assert!(check(c.clone()).unwrap().telemetry_labels.is_empty());
        let labels = prost_types::Struct {
            fields: [
                ("service_name".to_owned(), string("svc")),
                ("service_namespace".to_owned(), string("ns")),
                ("other".to_owned(), string("x")),
                (
                    "service_namespace_number".to_owned(),
                    prost_types::Value {
                        kind: Some(Kind::NumberValue(1.0)),
                    },
                ),
            ]
            .into_iter()
            .collect(),
        };
        let mut metadata = core_pb::Metadata::default();
        metadata
            .filter_metadata
            .insert("com.google.csm.telemetry_labels".to_owned(), labels.clone());
        metadata
            .filter_metadata
            .insert("some.other.filter".to_owned(), labels);
        c.metadata = Some(metadata);
        let got = check(c.clone()).unwrap().telemetry_labels;
        let want: Vec<(&str, &str)> = vec![("service_name", "svc"), ("service_namespace", "ns")];
        let got: Vec<(&str, &str)> = got.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        assert_eq!(got, want);
        // A field of another kind is left out.
        let mut number = c;
        let metadata = number.metadata.as_mut().unwrap();
        let labels = metadata
            .filter_metadata
            .get_mut("com.google.csm.telemetry_labels")
            .unwrap();
        labels.fields.insert(
            "service_name".to_owned(),
            prost_types::Value {
                kind: Some(Kind::BoolValue(true)),
            },
        );
        let got = check(number).unwrap().telemetry_labels;
        assert!(!got.contains_key("service_name"), "{got:?}");
    }

    #[test]
    fn circuit_breaking_and_lrs() {
        let mut c = eds_cluster("c", "");
        c.circuit_breakers = Some(cluster_pb::CircuitBreakers {
            thresholds: vec![
                cluster_pb::circuit_breakers::Thresholds {
                    priority: core_pb::RoutingPriority::High as i32,
                    max_requests: Some(1),
                    ..Default::default()
                },
                cluster_pb::circuit_breakers::Thresholds {
                    priority: core_pb::RoutingPriority::Default as i32,
                    max_requests: Some(77),
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        c.lrs_server = Some(core_pb::ConfigSource {
            config_source_specifier: Some(core_pb::config_source::ConfigSourceSpecifier::Self_(
                Default::default(),
            )),
            ..Default::default()
        });
        let got = check(c).unwrap();
        assert_eq!(got.max_concurrent_requests, 77);
        assert!(got.lrs_to_self);

        let mut c = eds_cluster("c", "");
        c.lrs_server = Some(crate::resource::listener::tests::ads());
        check_err(c, "only self");
    }

    #[test]
    fn logical_dns_cluster() {
        let mut c = eds_cluster("dns", "");
        c.cluster_discovery_type =
            Some(ClusterDiscoveryType::Type(DiscoveryType::LogicalDns as i32));
        c.load_assignment = Some(cla(
            "dns",
            vec![locality(
                "a",
                0,
                1,
                vec![lb_endpoint("dns.example.com", 443)],
            )],
        ));
        let got = check(c.clone()).unwrap();
        assert_eq!(
            got.kind,
            ClusterKind::LogicalDns {
                host: "dns.example.com".into(),
                port: 443
            }
        );

        c.load_assignment = Some(cla(
            "dns",
            vec![locality(
                "a",
                0,
                1,
                vec![lb_endpoint("a", 1), lb_endpoint("b", 1)],
            )],
        ));
        check_err(c.clone(), "exactly one endpoint");
        c.load_assignment = Some(cla("dns", vec![]));
        check_err(c.clone(), "exactly one locality");
        c.load_assignment = None;
        check_err(c, "no load_assignment");
    }

    fn aggregate(clusters: &[&str]) -> cluster_pb::Cluster {
        cluster_pb::Cluster {
            name: "agg".into(),
            cluster_discovery_type: Some(ClusterDiscoveryType::ClusterType(
                cluster_pb::cluster::CustomClusterType {
                    name: AGGREGATE_CLUSTER_NAME.into(),
                    typed_config: Some(any(
                        AGGREGATE_CONFIG_TYPE,
                        &crate::pb::envoy::extensions::clusters::aggregate::v3::ClusterConfig {
                            clusters: clusters.iter().map(|s| s.to_string()).collect(),
                        },
                    )),
                },
            )),
            ..Default::default()
        }
    }

    #[test]
    fn aggregate_cluster() {
        let got = check(aggregate(&["a", "b"])).unwrap();
        assert_eq!(
            got.kind,
            ClusterKind::Aggregate {
                clusters: vec!["a".into(), "b".into()]
            }
        );
        check_err(aggregate(&[]), "lists no clusters");
        let mut c = aggregate(&["a"]);
        if let Some(ClusterDiscoveryType::ClusterType(ct)) = &mut c.cluster_discovery_type {
            ct.name = "envoy.clusters.other".into();
        }
        check_err(c, "unsupported custom cluster type");
    }

    fn with_policies(policies: Vec<prost_types::Any>) -> cluster_pb::Cluster {
        let mut c = eds_cluster("c", "");
        c.load_balancing_policy = Some(policy_list(policies));
        c
    }

    fn policy_list(policies: Vec<prost_types::Any>) -> cluster_pb::LoadBalancingPolicy {
        cluster_pb::LoadBalancingPolicy {
            policies: policies
                .into_iter()
                .map(|a| cluster_pb::load_balancing_policy::Policy {
                    typed_extension_config: Some(core_pb::TypedExtensionConfig {
                        name: "p".into(),
                        typed_config: Some(a),
                    }),
                })
                .collect(),
        }
    }

    #[test]
    fn legacy_lb_policies() {
        let mut c = eds_cluster("c", "");
        c.lb_policy = cluster_pb::cluster::LbPolicy::RingHash as i32;
        c.lb_config = Some(cluster_pb::cluster::LbConfig::RingHashLbConfig(
            cluster_pb::cluster::RingHashLbConfig {
                minimum_ring_size: Some(10),
                maximum_ring_size: Some(100),
                hash_function: 0,
            },
        ));
        assert_eq!(
            check(c.clone()).unwrap().lb_policy,
            LbPolicy::RingHash {
                min_ring_size: 10,
                max_ring_size: 100
            }
        );
        c.lb_config = Some(cluster_pb::cluster::LbConfig::RingHashLbConfig(
            cluster_pb::cluster::RingHashLbConfig {
                minimum_ring_size: Some(100),
                maximum_ring_size: Some(10),
                hash_function: 0,
            },
        ));
        check_err(c.clone(), "minimum_ring_size 100 > maximum_ring_size 10");
        c.lb_config = Some(cluster_pb::cluster::LbConfig::RingHashLbConfig(
            cluster_pb::cluster::RingHashLbConfig {
                hash_function: 1,
                ..Default::default()
            },
        ));
        check_err(c.clone(), "only XX_HASH");
        c.lb_config = Some(cluster_pb::cluster::LbConfig::RingHashLbConfig(
            cluster_pb::cluster::RingHashLbConfig {
                maximum_ring_size: Some(MAX_RING_SIZE + 1),
                ..Default::default()
            },
        ));
        check_err(c.clone(), "ring sizes must be");
        c.lb_config = None;
        assert_eq!(
            check(c.clone()).unwrap().lb_policy,
            LbPolicy::RingHash {
                min_ring_size: 1024,
                max_ring_size: MAX_RING_SIZE
            }
        );

        let mut c = eds_cluster("c", "");
        c.lb_policy = cluster_pb::cluster::LbPolicy::LeastRequest as i32;
        assert_eq!(
            check(c.clone()).unwrap().lb_policy,
            LbPolicy::WrrLocality(Box::new(LbPolicy::LeastRequest { choice_count: 2 }))
        );
        c.lb_config = Some(cluster_pb::cluster::LbConfig::LeastRequestLbConfig(
            cluster_pb::cluster::LeastRequestLbConfig {
                choice_count: Some(1),
                ..Default::default()
            },
        ));
        check_err(c, "choice_count must be at least 2");

        let mut c = eds_cluster("c", "");
        c.lb_policy = cluster_pb::cluster::LbPolicy::Maglev as i32;
        check_err(c, "unsupported lb_policy");
    }

    #[test]
    fn load_balancing_policy_list() {
        let ring = any(
            "envoy.extensions.load_balancing_policies.ring_hash.v3.RingHash",
            &lb_pb::ring_hash::v3::RingHash {
                minimum_ring_size: Some(5),
                ..Default::default()
            },
        );
        let unknown = any("custom.Policy", &core_pb::Locality::default());
        let typed_struct = any(
            "xds.type.v3.TypedStruct",
            &crate::pb::xds::r#type::v3::TypedStruct {
                type_url: "type.googleapis.com/custom.Policy".into(),
                value: None,
            },
        );
        let got = check(with_policies(vec![
            unknown.clone(),
            typed_struct,
            ring.clone(),
        ]))
        .unwrap();
        assert_eq!(
            got.lb_policy,
            LbPolicy::RingHash {
                min_ring_size: 5,
                max_ring_size: MAX_RING_SIZE
            }
        );

        let pf = any(
            "envoy.extensions.load_balancing_policies.pick_first.v3.PickFirst",
            &lb_pb::pick_first::v3::PickFirst {
                shuffle_address_list: true,
            },
        );
        let wrr_locality = any(
            "envoy.extensions.load_balancing_policies.wrr_locality.v3.WrrLocality",
            &lb_pb::wrr_locality::v3::WrrLocality {
                endpoint_picking_policy: Some(policy_list(vec![pf])),
            },
        );
        assert_eq!(
            check(with_policies(vec![wrr_locality])).unwrap().lb_policy,
            LbPolicy::WrrLocality(Box::new(LbPolicy::PickFirst {
                shuffle_address_list: true
            }))
        );

        let wrr = any(
            "envoy.extensions.load_balancing_policies.client_side_weighted_round_robin.v3.ClientSideWeightedRoundRobin",
            &lb_pb::client_side_weighted_round_robin::v3::ClientSideWeightedRoundRobin {
                blackout_period: Some(dur(1, 0)),
                weight_update_period: Some(dur(0, 1_000_000)),
                ..Default::default()
            },
        );
        match check(with_policies(vec![wrr])).unwrap().lb_policy {
            LbPolicy::WeightedRoundRobin(w) => {
                assert_eq!(w.blackout_period, Duration::from_secs(1));
                assert_eq!(w.weight_update_period, Duration::from_millis(100));
                assert_eq!(w.weight_expiration_period, Duration::from_secs(180));
                assert_eq!(w.error_utilization_penalty, 1.0);
                assert!(!w.enable_oob_load_report);
            }
            other => panic!("{other:?}"),
        }

        let rr = any(
            "envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin",
            &lb_pb::round_robin::v3::RoundRobin::default(),
        );
        assert_eq!(
            check(with_policies(vec![rr])).unwrap().lb_policy,
            LbPolicy::RoundRobin
        );

        check_err(with_policies(vec![unknown]), "no supported policy");
        check_err(with_policies(vec![]), "no supported policy");

        // Nesting deeper than the limit is rejected.
        let mut nested = policy_list(vec![ring]);
        for _ in 0..MAX_LB_POLICY_DEPTH {
            nested = policy_list(vec![any(
                "envoy.extensions.load_balancing_policies.wrr_locality.v3.WrrLocality",
                &lb_pb::wrr_locality::v3::WrrLocality {
                    endpoint_picking_policy: Some(nested),
                },
            )]);
        }
        let mut c = eds_cluster("c", "");
        c.load_balancing_policy = Some(nested);
        check_err(c, "nests more than");
    }

    #[test]
    fn outlier_detection() {
        let mut c = eds_cluster("c", "");
        c.outlier_detection = Some(cluster_pb::OutlierDetection {
            interval: Some(dur(1, 0)),
            max_ejection_percent: Some(50),
            enforcing_success_rate: Some(0),
            enforcing_failure_percentage: Some(20),
            failure_percentage_threshold: Some(60),
            ..Default::default()
        });
        let od = check(c).unwrap().outlier_detection.unwrap();
        assert_eq!(od.interval, Duration::from_secs(1));
        assert_eq!(od.base_ejection_time, Duration::from_secs(30));
        assert_eq!(od.max_ejection_time, Duration::from_secs(300));
        assert_eq!(od.max_ejection_percent, 50);
        assert_eq!(od.success_rate, None);
        assert_eq!(
            od.failure_percentage,
            Some(FailurePercentageEjection {
                threshold: 60,
                enforcement_percentage: 20,
                minimum_hosts: 5,
                request_volume: 50
            })
        );

        let mut c = eds_cluster("c", "");
        c.outlier_detection = Some(cluster_pb::OutlierDetection::default());
        let od = check(c).unwrap().outlier_detection.unwrap();
        assert_eq!(
            od.success_rate,
            Some(SuccessRateEjection {
                stdev_factor: 1900,
                enforcement_percentage: 100,
                minimum_hosts: 5,
                request_volume: 100
            })
        );
        assert_eq!(od.failure_percentage, None);

        let mut c = eds_cluster("c", "");
        c.outlier_detection = Some(cluster_pb::OutlierDetection {
            max_ejection_percent: Some(101),
            ..Default::default()
        });
        check_err(c, "max_ejection_percent 101 is over 100");
        let mut c = eds_cluster("c", "");
        c.outlier_detection = Some(cluster_pb::OutlierDetection {
            interval: Some(dur(-1, 0)),
            ..Default::default()
        });
        check_err(c, "interval");
    }

    fn tls(common: tls_pb::CommonTlsContext) -> cluster_pb::Cluster {
        upstream(tls_pb::UpstreamTlsContext {
            common_tls_context: Some(common),
            ..Default::default()
        })
    }

    fn upstream(u: tls_pb::UpstreamTlsContext) -> cluster_pb::Cluster {
        let mut c = eds_cluster("c", "");
        c.transport_socket = Some(core_pb::TransportSocket {
            name: "envoy.transport_sockets.tls".into(),
            config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
                UPSTREAM_TLS_TYPE,
                &u,
            ))),
        });
        c
    }

    // gRFC A101.
    #[test]
    fn upstream_tls_sni() {
        let with = |sni: &str| {
            upstream(tls_pb::UpstreamTlsContext {
                common_tls_context: Some(with_roots("roots")),
                sni: sni.into(),
                auto_host_sni: true,
                auto_sni_san_validation: true,
                ..Default::default()
            })
        };
        let t = check(with("a.example")).unwrap().upstream_tls.unwrap();
        assert_eq!(
            (t.sni.as_str(), t.auto_host_sni, t.auto_sni_san_validation),
            ("a.example", true, true)
        );
        // At most 255 characters.
        assert_eq!(
            check(with(&"a".repeat(255)))
                .unwrap()
                .upstream_tls
                .unwrap()
                .sni
                .len(),
            255
        );
        check_err(with(&"a".repeat(256)), "sni must be at most 255 characters");
        // GRPC_EXPERIMENTAL_XDS_SNI=false: ignored, even too long.
        let mut off = ctx();
        off.experiments.xds_sni = false;
        let bytes = with(&"a".repeat(256)).encode_to_vec();
        let t = decode(&bytes, &off)
            .unwrap()
            .1
            .unwrap()
            .upstream_tls
            .unwrap();
        assert_eq!(
            (t.sni.as_str(), t.auto_host_sni, t.auto_sni_san_validation),
            ("", false, false)
        );
    }

    fn provider(name: &str) -> tls_pb::CertificateProviderPluginInstance {
        tls_pb::CertificateProviderPluginInstance {
            instance_name: name.into(),
            certificate_name: "cert".into(),
        }
    }

    fn with_roots(name: &str) -> tls_pb::CommonTlsContext {
        tls_pb::CommonTlsContext {
            validation_context_type: Some(
                tls_pb::common_tls_context::ValidationContextType::ValidationContext(
                    tls_pb::CertificateValidationContext {
                        ca_certificate_provider_instance: Some(provider(name)),
                        match_subject_alt_names: vec![matcher_pb::StringMatcher {
                            ignore_case: false,
                            match_pattern: Some(matcher_pb::string_matcher::MatchPattern::Exact(
                                "spiffe://x".into(),
                            )),
                        }],
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }
    }

    #[test]
    fn upstream_tls() {
        let mut common = with_roots("roots");
        common.tls_certificate_provider_instance = Some(provider("id"));
        let t = check(tls(common)).unwrap().upstream_tls.unwrap();
        assert_eq!(
            t.roots,
            RootCerts::Provider(CertificateProviderInstance {
                instance_name: "roots".into(),
                certificate_name: "cert".into()
            })
        );
        assert_eq!(t.identity.unwrap().instance_name, "id");
        assert_eq!(t.san_matchers.len(), 1);
        assert!(t.san_matchers[0].matches("spiffe://x"));

        // Combined context with the legacy provider instance field.
        let combined = tls_pb::CommonTlsContext {
            validation_context_type: Some(
                tls_pb::common_tls_context::ValidationContextType::CombinedValidationContext(
                    tls_pb::common_tls_context::CombinedCertificateValidationContext {
                        default_validation_context: Some(Default::default()),
                        validation_context_certificate_provider_instance: Some(
                            tls_pb::common_tls_context::CertificateProviderInstance {
                                instance_name: "roots".into(),
                                certificate_name: String::new(),
                            },
                        ),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let t = check(tls(combined)).unwrap().upstream_tls.unwrap();
        assert!(matches!(t.roots, RootCerts::Provider(_)));
        assert_eq!(t.identity, None);

        // System roots.
        let system = tls_pb::CommonTlsContext {
            validation_context_type: Some(
                tls_pb::common_tls_context::ValidationContextType::ValidationContext(
                    tls_pb::CertificateValidationContext {
                        system_root_certs: Some(Default::default()),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        assert_eq!(
            check(tls(system)).unwrap().upstream_tls.unwrap().roots,
            RootCerts::System
        );
    }

    #[test]
    fn invalid_upstream_tls() {
        check_err(tls(with_roots("missing")), "not in the bootstrap");
        check_err(
            tls(tls_pb::CommonTlsContext::default()),
            "no validation context",
        );
        check_err(
            tls(tls_pb::CommonTlsContext {
                validation_context_type: Some(
                    tls_pb::common_tls_context::ValidationContextType::ValidationContext(
                        Default::default(),
                    ),
                ),
                ..Default::default()
            }),
            "no root certificate provider",
        );
        let mut common = with_roots("roots");
        common.tls_certificates = vec![Default::default()];
        check_err(tls(common), "tls_certificates");
        let mut common = with_roots("roots");
        common.tls_params = Some(Default::default());
        check_err(tls(common), "tls_params");
        let mut common = with_roots("roots");
        common.tls_certificate_provider_instance = Some(provider("nope"));
        check_err(tls(common), "not in the bootstrap");

        let mut c = eds_cluster("c", "");
        c.transport_socket = Some(core_pb::TransportSocket {
            name: "raw".into(),
            config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
                "envoy.extensions.transport_sockets.raw_buffer.v3.RawBuffer",
                &core_pb::Locality::default(),
            ))),
        });
        check_err(c, "unsupported transport socket");
    }

    /// gRFC A86: `Http11ProxyUpstreamTransport` turns on HTTP CONNECT, and
    /// its own transport socket is read as the cluster's would be.
    #[test]
    fn lrs_report_endpoint_metrics() {
        let mut c = eds_cluster("c", "");
        c.lrs_report_endpoint_metrics = [
            "cpu_utilization",
            "application_utilization",
            "named_metrics.queue",
            "rps_fractional",
            "unknown",
        ]
        .map(str::to_owned)
        .to_vec();
        let p = check(c.clone()).unwrap().lrs_report_endpoint_metrics;
        assert!(p.cpu_utilization() && p.application_utilization() && !p.mem_utilization());
        assert_eq!(
            p.named_metric("queue").as_deref(),
            Some("named_metrics.queue")
        );
        assert_eq!(p.named_metric("other"), None);
        // Every named metric, and memory.
        c.lrs_report_endpoint_metrics = ["named_metrics.*", "mem_utilization"]
            .map(str::to_owned)
            .to_vec();
        let p = check(c.clone()).unwrap().lrs_report_endpoint_metrics;
        assert!(p.mem_utilization() && !p.cpu_utilization());
        assert_eq!(p.named_metric("any").as_deref(), Some("named_metrics.any"));
        // Nothing by default.
        let none = check(eds_cluster("c", ""))
            .unwrap()
            .lrs_report_endpoint_metrics;
        assert_eq!(none, MetricPropagation::default());
        assert_eq!(none.named_metric("queue"), None);
        // GRPC_EXPERIMENTAL_XDS_ORCA_LRS_PROPAGATION=false: the field isn't
        // read, and every named metric goes under its own name (A64).
        let mut ctx = ctx();
        ctx.experiments.orca_lrs_propagation = false;
        let (_, r) = decode(&c.encode_to_vec(), &ctx).unwrap();
        let legacy = r.unwrap().lrs_report_endpoint_metrics;
        assert!(!legacy.mem_utilization());
        assert_eq!(legacy.named_metric("queue").as_deref(), Some("queue"));
    }

    #[test]
    fn metric_propagation_json_round_trips() {
        for p in [
            MetricPropagation::parse(&["cpu_utilization".into(), "named_metrics.q".into()]),
            MetricPropagation::parse(&["named_metrics.*".into(), "mem_utilization".into()]),
            MetricPropagation::legacy(),
            MetricPropagation::default(),
        ] {
            assert_eq!(MetricPropagation::from_json(&p.to_json()), Some(p));
        }
        assert_eq!(
            MetricPropagation::from_json(&serde_json::json!({})),
            Some(MetricPropagation::default())
        );
        for bad in [
            serde_json::json!({"cpuUtilization": 1}),
            serde_json::json!({"namedMetrics": "q"}),
            serde_json::json!({"namedMetrics": [1]}),
        ] {
            assert_eq!(MetricPropagation::from_json(&bad), None, "{bad}");
        }
    }

    #[test]
    fn http_connect_needs_its_guard() {
        // Without GRPC_EXPERIMENTAL_XDS_HTTP_CONNECT the wrapper is an
        // unsupported transport socket, as in C++.
        let mut c = eds_cluster("c", "");
        c.transport_socket = Some(core_pb::TransportSocket {
            name: "envoy.transport_sockets.http_11_proxy".into(),
            config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
                HTTP_11_PROXY_TYPE,
                &http_11_pb::Http11ProxyUpstreamTransport::default(),
            ))),
        });
        let (_, r) = decode(&c.encode_to_vec(), &DecodeContext::default()).unwrap();
        let err = r.unwrap_err();
        assert!(
            err.message().contains("unsupported transport socket"),
            "{err}"
        );
    }

    #[test]
    fn http_connect_wraps_the_transport_socket() {
        fn wrapped(inner: Option<core_pb::TransportSocket>) -> cluster_pb::Cluster {
            let mut c = eds_cluster("c", "");
            c.transport_socket = Some(core_pb::TransportSocket {
                name: "envoy.transport_sockets.http_11_proxy".into(),
                config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any(
                    HTTP_11_PROXY_TYPE,
                    &http_11_pb::Http11ProxyUpstreamTransport {
                        transport_socket: inner,
                        default_proxy_address: None,
                    },
                ))),
            });
            c
        }
        let plain = check(wrapped(None)).unwrap();
        assert!(plain.http_connect);
        assert_eq!(plain.upstream_tls, None);
        let secured = check(wrapped(tls(with_roots("roots")).transport_socket)).unwrap();
        assert!(secured.http_connect);
        assert!(secured.upstream_tls.is_some());
        assert!(!check(tls(with_roots("roots"))).unwrap().http_connect);
        assert!(!check(eds_cluster("c", "")).unwrap().http_connect);
        // Only TLS may be wrapped: not another wrapper, nor anything else.
        check_err(
            wrapped(wrapped(None).transport_socket),
            "unsupported transport socket",
        );
        let mut bad = wrapped(None);
        if let Some(core_pb::TransportSocket {
            config_type: Some(core_pb::transport_socket::ConfigType::TypedConfig(any)),
            ..
        }) = &mut bad.transport_socket
        {
            any.value = vec![0xff];
        }
        check_err(bad, "cannot decode Http11ProxyUpstreamTransport");
    }

    /// gRFC A83: cluster metadata, typed values first.
    #[test]
    fn cluster_metadata() {
        use crate::resource::MetadataValue;
        let mut c = eds_cluster("c", "");
        c.metadata = Some(core_pb::Metadata {
            filter_metadata: [(
                "k".to_owned(),
                prost_types::Struct {
                    fields: [(
                        "a".to_owned(),
                        prost_types::Value {
                            kind: Some(prost_types::value::Kind::BoolValue(true)),
                        },
                    )]
                    .into(),
                },
            )]
            .into(),
            ..Default::default()
        });
        let parsed = check(c.clone()).unwrap();
        assert_eq!(
            parsed.metadata.get("k"),
            Some(&MetadataValue::Json(serde_json::json!({"a": true})))
        );
        c.metadata = Some(core_pb::Metadata {
            typed_filter_metadata: [(
                "bad".to_owned(),
                any("envoy.config.core.v3.Address", &core_pb::Address::default()),
            )]
            .into(),
            ..Default::default()
        });
        check_err(c, "socket_address is not set");
    }

    #[test]
    fn invalid_clusters() {
        let mut c = eds_cluster("c", "");
        c.cluster_discovery_type = None;
        check_err(c, "Static");
        let mut c = eds_cluster("c", "");
        c.cluster_discovery_type =
            Some(ClusterDiscoveryType::Type(DiscoveryType::StrictDns as i32));
        check_err(c, "unsupported cluster type");
        let mut c = eds_cluster("c", "");
        c.eds_cluster_config = None;
        check_err(c, "no eds_cluster_config");
        let mut c = eds_cluster("c", "");
        c.eds_cluster_config.as_mut().unwrap().eds_config = None;
        check_err(c, "eds_config");
        check_err(
            eds_cluster("xdstp://auth/envoy.config.cluster.v3.Cluster/c", ""),
            "needs a service_name",
        );
    }
}

#[cfg(test)]
mod override_host_tests {
    use super::tests::eds_cluster;
    use super::*;
    use crate::pb::envoy::config::core::v3 as core_pb;

    fn statuses(c: cluster_pb::Cluster) -> VResult<Vec<HealthStatus>> {
        let (_, r) = decode(&c.encode_to_vec(), &DecodeContext::default()).unwrap();
        r.map(|c| c.override_host_status)
    }

    #[test]
    fn override_host_statuses() {
        assert_eq!(
            statuses(eds_cluster("c", "")).unwrap(),
            vec![HealthStatus::Unknown, HealthStatus::Healthy]
        );
        let mut c = eds_cluster("c", "");
        c.common_lb_config = Some(cluster_pb::cluster::CommonLbConfig {
            override_host_status: Some(core_pb::HealthStatusSet {
                statuses: vec![
                    core_pb::HealthStatus::Draining as i32,
                    core_pb::HealthStatus::Unhealthy as i32,
                    core_pb::HealthStatus::Draining as i32,
                ],
            }),
            ..Default::default()
        });
        assert_eq!(statuses(c.clone()).unwrap(), vec![HealthStatus::Draining]);
        c.common_lb_config
            .as_mut()
            .unwrap()
            .override_host_status
            .as_mut()
            .unwrap()
            .statuses
            .push(99);
        assert!(statuses(c).is_err());
    }
}
